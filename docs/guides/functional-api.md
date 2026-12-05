# Functional API

<p class="subtitle">Wrap ordinary functions with persistence, interrupts and streaming.</p>

The Functional API runs a plain function under the same runtime as a graph: the function is wrapped in
an **entrypoint**, the calls it makes are wrapped in **tasks**, and the runtime records what finished.
An entrypoint is the function the caller invokes; a task is a function whose result is remembered, so a
resumed run does not repeat work that already completed. The style fits logic that already reads as a
function with branches and loops and needs durability without a declared state schema. The
[Graph API](graph-api/index.md) stays the choice when several steps read and write one shared state, or
when the flow has to be drawn before it is written.

## The two decorators

An entrypoint is a callable the caller invokes, and a task is a function that an entrypoint calls. The
decorators add no new execution model: `@entrypoint` compiles a one-node graph named `entrypoint`, so
checkpoints, interrupts, streaming and the retry machinery keep working, and `@task` remembers the
result of one call, keyed by the task name and the input.

<figure class="dg">
--8<-- "snippets/diagrams/func-entrypoint-tasks.svg"
<figcaption><strong>Figure 1.</strong> One entrypoint calls four tasks on two independent chains, and every finished result is recorded on the entrypoint's checkpoint.</figcaption>
</figure>

Reading the picture left to right: the caller invokes the entrypoint once, the function body runs as a
single node, and each task call is an ordinary function call inside it. The upper chain passes one
task's result into the next, which is how a pipeline is expressed; the lower chain shares nothing with
it. Both chains execute one call after the other, because task calls are inline — the two rows show
independent work, not parallel work. The band on the right is the checkpoint: the entrypoint's return
value becomes the run's output, and the results of finished tasks are stored beside it so a resume can
serve them without running the body again.

## Where a task result is kept

Three different stores can serve a task result, and they differ in how long the result survives. The
module that implements this is `src/functional.rs`; the suite in `tests/functional.rs` covers each row.

| Storage | Attached by | Survives |
|---|---|---|
| Per-run result cache | Always | One run |
| `Checkpoint.task_results` | Compiling with a checkpointer | A resume of the same thread |
| Store namespace `["functional", <task>]` | A `BaseStore` on the graph or the run | Every later run |

The distinction matters because the two long-lived layers answer different questions. The checkpoint
answers "this thread already did that step", so an `interrupt()` in the middle of an entrypoint costs
nothing on resume. The store answers "this input was already computed somewhere", so a second thread
with the same input reuses the first thread's work.

!!! note "Task identity is the input, not the call site"
    A task result is keyed by the task name plus a hash of the serialized input. Two calls with equal
    inputs share one result, and a call with a different input runs again. Inputs therefore have to be
    JSON-serializable and stable: a value that serializes differently on two runs defeats the memo.

## A first entrypoint

The smallest program: one task, one entrypoint, one checkpoint.

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint, task


@task
def double(n: int) -> int:
    return n * 2


@entrypoint(checkpointer=InMemorySaver())
def workflow(n: int) -> int:
    return double(n).result() + 1


config = {"configurable": {"thread_id": "functional"}}
print(workflow.invoke(3, config))            # 7
print(workflow.get_state(config).values)     # 7
```

Three things are worth noticing:

- The entrypoint's argument is the whole run input and its return value is the whole run output. There
  is no channel schema to declare, and `get_state(...).values` reports the returned value.
- `.result()` unwraps the task call. The call itself has already run by the time the handle exists, so
  `.result()` never blocks on work that has not started.
- The `thread_id` is what makes the checkpoint addressable. Without it a checkpointer raises rather
  than guessing a thread.

## Tasks execute inline

A task call runs the function immediately and hands back a resolved handle. Two calls therefore cost
the sum of their durations, not the maximum — the opposite of two nodes scheduled into one super-step.

```python
import time

import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task


@task
def slow(n: int) -> int:
    time.sleep(0.2)
    return n


@entrypoint()
def workflow(n: int) -> int:
    first = slow(n)          # the body runs here
    second = slow(n + 1)     # ... and this body runs after it
    return first.result() + second.result()


started = time.perf_counter()
print(workflow.invoke(1), round(time.perf_counter() - started, 1))   # 3 0.4
```

Parallel task scheduling is listed as a limitation of the implementation, not as a missing option. The
Rust side offers the concurrent form explicitly: `functional::async_task` returns an `AsyncTaskCall`
whose `call` is a future, and independent calls can be awaited together with `tokio::join!`.

## Interrupts and resume

`interrupt()` works inside an entrypoint exactly as it does inside a node. The run pauses, the caller
receives an interrupt payload, and `Command(resume=...)` continues by re-running the function from the
top; finished tasks are served from the checkpoint instead of running again.

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint, task

runs = []


@task
def prepare(n: int) -> int:
    runs.append(n)
    return n * 10


@entrypoint(checkpointer=InMemorySaver())
def flow(n: int) -> str:
    first = prepare(n).result()
    answer = lg.interrupt("approve?")
    return f"{first}:{answer}"


config = {"configurable": {"thread_id": "approval"}}
print(flow.invoke(2, config))                          # {'__interrupt__': [Interrupt(...)]}
print(flow.invoke(lg.Command(resume="yes"), config))   # 20:yes
print(runs)                                            # [2] — prepare ran once
```

The re-run is the mechanism, and the recorded task result is what makes it cheap. Everything before the
`interrupt()` executes a second time; only the task bodies are skipped.

## `entrypoint.final` and `previous`

A run often has two different results: the value the caller should see, and the value the next run of
the same thread should start from. `entrypoint.final(value=…, save=…)` separates them, and a parameter
named `previous` receives the saved value of the last run.

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint


@entrypoint(checkpointer=InMemorySaver())
def total(n: int, previous=None) -> int:
    running = (previous or 0) + n
    return entrypoint.final(value=running, save=running * 100)


config = {"configurable": {"thread_id": "counter"}}
print(total.invoke(1, config))     # 1
print(total.invoke(2, config))     # 102 — previous was the saved 100
```

`previous` is `None` on the first run of a thread, which is why the example folds it with `or 0`. The
saved value is written to a private channel, so it survives without appearing in the caller's result.

## Streaming

`stream()` defaults to `updates`, and the entrypoint translates the engine's chunks back into the shape
the functional API promises: one chunk per finished task, then one for the entrypoint's return value.

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task


@task
def double(n: int) -> int:
    return n * 2


@entrypoint()
def workflow(n: int) -> int:
    return double(n).result() + double(n + 1).result()


print(list(workflow.stream(1)))                        # [{'double': 2}, {'double': 4}, {'workflow': 6}]
print(list(workflow.stream(1, stream_mode="values")))  # [6]
```

On a resume the chunk list is trimmed: tasks that ran before the pause do not reappear as updates, so a
consumer sees each task result once.

## Choosing between the two APIs

Both APIs share the runtime, the checkpointers and the store, so the question is about shape rather than
about features.

| Situation | Use | Why |
|---|---|---|
| A pipeline that is already a function with loops and branches | Functional API | The control flow stays Python, and only durability is added |
| A handful of independent calls that need caching | Functional API | `@task` supplies the memo without a state schema |
| Human approval in the middle of a linear process | Functional API | `interrupt()` inside the entrypoint pauses the whole run |
| Several steps that read and update one shared state | [Graph API](graph-api/index.md) | Channels and reducers express the sharing explicitly |
| Cycles that must be visible, streamed and inspected per step | [Graph API](graph-api/index.md) | Each super-step is observable; the functional body is one step |
| A flow that has to be drawn for review | [Graph API](graph-api/index.md) | `compile()` produces the picture; the functional body does not |
| Retries or timeouts per step | [Graph API](graph-api/index.md) | Policies attach to nodes, not to task decorators |

The rule of thumb: reach for the functional style when the function would be written anyway, and reach
for the Graph API when the shape of the flow is the thing being designed.

## Common pitfalls

| Pitfall | What happens | Fix |
|---|---|---|
| Expecting two task calls to overlap | The calls run inline, so the durations add up | Use the Graph API, or `async_task` with `tokio::join!` in Rust |
| Relying on the memo without a store or checkpointer | Tasks run again in every run | Attach a `BaseStore` or a checkpointer |
| Changing a task's input between runs | The key changes, so the memo misses | Keep inputs stable and serializable |
| Passing `retry_policy=` or `timeout=` to a decorator | The Python decorators accept the keywords and ignore them | Attach policies to nodes in a graph, or retry at the call site |
| Calling a task outside a run | The result is computed but never recorded | Call tasks from inside an entrypoint body |
| Assuming `previous` starts at a default | It is `None` on the first run of a thread | Fold it with a default, as the example does |

## The functional API from Rust

The Rust crate exposes the same pair as `functional::task` and `functional::entrypoint`. `entrypoint`
returns a `StateGraph` with a single node, so `compile()` and `compile_with()` behave exactly as they do
for a hand-built graph.

```rust
// From tests/functional.rs (functional API suite).
use std::sync::Arc;

use langgraph_rs::functional::{entrypoint, task};
use langgraph_rs::{InMemoryStore, RunConfig, State, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Doc {
    value: i64,
}

impl State for Doc {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let add = task("add-one", |input: i64| Ok(input + 1));
    let store = Arc::new(InMemoryStore::new());

    let graph = entrypoint(move |state: Doc| {
        let first = add.call(state.value)?;
        let second = add.call(first)?;
        Ok(Doc { value: second })
    })
    .with_store(store.clone())
    .compile()
    .unwrap();

    let first = graph.invoke(&Doc { value: 1 }, &RunConfig::new()).unwrap();
    assert_eq!(first.value, 3);
}
```

`TaskCall::call` takes the task input by value and returns the output, so the entrypoint closure reads
like the Python function. With a store attached, the second `invoke` with the same input returns the
recorded results and the task bodies do not run again.

## Next steps

- [Async](async.md) — Await async nodes, run supersteps concurrently, and cancel safely
- [Thinking in the Graph API](thinking-in-graph-api.md) — Five decisions that determine how a graph reads
- [Workflows and agents](workflows-and-agents.md) — Six orchestration shapes, each a complete program
