# Async

<p class="subtitle">Await async nodes, run supersteps concurrently, and cancel safely.</p>

Async is opt-in and it changes one thing: how a node's work is awaited. A graph with `async def` nodes
keeps the same channels, the same reducers, the same checkpoints and the same streamed chunks as its
synchronous twin; what changes is that a step's tasks can wait on I/O at the same time instead of one
after another. The `async` Cargo feature is what supplies the executor, and the Python bindings are
built on top of it.

## What the `async` feature turns on

The feature gate is a build choice, not a runtime one. It pulls in Tokio and `futures` and exposes the
async builder, the async compiled graph, the async checkpointer port and the async entrypoint.

| Feature | Adds | Notes |
|---|---|---|
| `async` | `tokio`, `futures`, `AsyncStateGraph`, `AsyncCompiledGraph`, `AsyncContext`, `AsyncCheckpointer`, `async_task`, `async_entrypoint` | The only gate that turns async on |
| `python` | The PyO3 extension module | Implies `async`, because the bindings carry an async twin of every compiled graph |
| `python-async` | The bridge that drives the async graph from `ainvoke` / `astream` | Implies `python` and `async` |

Two consequences follow. A build with `--features python` already contains the async graph, so an
`AsyncStateGraph` exists wherever the bindings do. A build with only the default features has no
executor at all, and `AsyncStateGraph` is not compiled.

## One super-step, several awaits

A super-step is still the unit of progress: everything scheduled for the step is awaited, the writes
merge, the checkpoint is written, and then the edges choose the next step. In an async graph the
awaiting part happens concurrently — the executor drives every future of the step through one bounded
window, so a Rust node waiting on a socket does not hold up its siblings.

<figure class="dg">
--8<-- "snippets/diagrams/async-superstep-concurrency.svg"
<figcaption><strong>Figure 1.</strong> One super-step in an async graph: the scheduler takes the tasks, the executor polls their futures together, the writes merge, and the checkpoint is written before the edges route.</figcaption>
</figure>

Reading the picture left to right: the scheduler hands the step's tasks to the executor, which polls
each node future in turn. A future that reaches an `.await` yields, so the executor moves on to the
next node while the first one waits; that is the whole of the concurrency. The window is bounded by
`max_concurrency`, so a step with a hundred `Send` tasks runs at most that many at once. Once every
future has produced its writes, the merge and the checkpoint behave exactly as they do for a
synchronous graph.

## Async nodes

A node becomes asynchronous by being an `async def` function. The graph accepts it in either builder,
and `ainvoke` drives it.

```python
import asyncio

import langgraph_rs as lg


async def bump(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", bump)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))   # {'value': 1}
```

`ainvoke` on a graph built by `StateGraph` runs the synchronous engine on a worker thread and awaits
that thread, so the event loop stays free while the graph runs. `ainvoke` on a graph built by
`AsyncStateGraph` awaits the native executor instead. The observable difference is in the next section.

## Parallel supersteps, measured

Two nodes scheduled into the same super-step run on two threads of the engine's pool, and each of them
drives its coroutine on its own event loop. Two independent 0.2 s nodes therefore finish in about
0.21 s.

```python
import asyncio
import time

import langgraph_rs as lg


def slow_node(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}

    return node


graph = lg.StateGraph({"items": "append"})
graph.add_node("a", slow_node(1))
graph.add_node("b", slow_node(2))
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

started = time.perf_counter()
print(asyncio.run(graph.compile().ainvoke({"items": []})),
      round(time.perf_counter() - started, 1))       # {'items': [1, 2]} 0.2
```

The same program on `AsyncStateGraph` produces the same state and a different timing, because the
executor polls a step's futures on one task and each Python coroutine occupies that task until it
returns:

```python
import asyncio
import time

import langgraph_rs as lg


def slow_node(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}

    return node


graph = lg.AsyncStateGraph({"items": "append"})
graph.add_node("a", slow_node(1))
graph.add_node("b", slow_node(2))
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

started = time.perf_counter()
print(asyncio.run(graph.compile().ainvoke({"items": []})),
      round(time.perf_counter() - started, 1))       # {'items': [1, 2]} 0.4
```

| Build | Two 0.2 s nodes | Three 0.2 s nodes |
|---|---|---|
| `StateGraph` with `async def` nodes | ≈0.21 s | ≈0.22 s |
| `AsyncStateGraph` with `async def` nodes | ≈0.42 s | ≈0.63 s |

Both rows are reproducible on this repository's build. The first build overlaps the coroutines
because the engine's pool runs them on separate threads; the second serializes them because one
executor task drives the whole step. Rust async nodes do not have this constraint: their futures are
plain Rust futures, so a `.await` on a socket yields to the executor and the window fills.

## The async surface

The compiled graph mirrors its synchronous surface with `a`-prefixed methods, and both families return
the same shapes.

| Call | Returns | Notes |
|---|---|---|
| `ainvoke(input, config)` | The final state | Runs on the async executor, or on a worker thread for a sync builder |
| `abatch(inputs, config)` | A list of results | Preserves input order; respects `max_concurrency` |
| `astream(input, config, stream_mode=…)` | An async iterator of chunks | Defaults to `updates`, like the synchronous `stream` |
| `astream_events(input, config, version=…)` | An async iterator of events | `v2` yields an async generator; `v3` returns an awaitable |
| `aget_state(config)` / `aget_state_history(config)` | A snapshot / a list of snapshots | History is newest first |
| `aupdate_state(config, values)` / `abulk_update_state(…)` | A snapshot | Edits the thread between runs |
| `aresume(thread_id, value)` / `aresume_from(…)` | The final state | Continues a paused thread |

Persistence works the same way for both: the saver is the same object, and `AsyncInMemorySaver`,
`AsyncPostgresSaver` and `AsyncRedisSaver` are its natively async variants. A Rust async graph accepts
either an `AsyncCheckpointer` or a plain synchronous `Checkpointer`; the second is called inline, and
wrapping it in `BlockingSaver` moves those calls onto a two-thread blocking runtime when the saver does
real I/O.

## Timeouts on async nodes

A timeout is only enforceable on a node whose execution can be stopped. A Python coroutine can be
cancelled at an `await`, so a coroutine node accepts a `timeout`; a synchronous Python function cannot,
so the builder refuses the combination at compile time.

```python
import asyncio

import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError


async def slow(state):
    await asyncio.sleep(0.3)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.1)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as error:
    print(error)   # Node 'slow' exceeded its run timeout of 0.100s (elapsed: ...).
```

The refusal is explicit and names the node:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", lambda state: {"value": state["value"] + 1}, timeout=0.5)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

try:
    graph.compile()
except ValueError as error:
    print(error)   # Node timeouts are only supported for async nodes ...
```

| Node kind | `timeout=` accepted | What is enforced |
|---|---|---|
| `async def` | Yes | The wait is cancelled with `asyncio.wait_for`, reported as `NodeTimeoutError` |
| Plain function | No | `compile()` raises `ValueError` before any run starts |
| Rust `AsyncStateGraph` node | Yes, via `add_node_with_timeout` / `set_timeout` | `TimeoutPolicy::run_timeout`; the failure is `Error::Timeout` |

Rust distinguishes two policies: `run_timeout` is enforced, while `idle_timeout` is stored for API
compatibility and is only constructed by the async executor. A node that must report progress can do
so with `AsyncContext::record_usage` or `custom`, which is what the idle watchdog watches.

## Cancellation

Cancelling the task that awaits `ainvoke` raises `CancelledError` in the caller. The graph does not
pretend the run never happened: the executor sets an abort flag, the engine honours it at the next
super-step boundary, and the run stops instead of finishing unattended.

```python
import asyncio

import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0.5)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)
app = graph.compile()


async def main():
    task = asyncio.ensure_future(app.ainvoke({"value": 0}))
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        print("cancelled")     # cancelled


asyncio.run(main())
```

For a stop that keeps the completed work and reports a reason, call `RunControl.request_drain(reason)` before
cancelling: the run then ends with `Graph drained: <reason>` at the same boundary, which is what
[Cooperative stop](cooperative-stop.md) is about.

## `AsyncStateGraph` is this project's builder

`AsyncStateGraph` is not part of LangGraph's Python API; it is this crate's async builder, exposed in
both languages. Its graph runs on Tokio, its Rust nodes receive the state by value plus an
`AsyncContext`, and its `add_edge` takes a single target rather than a list. A port that has to run
unchanged on LangGraph should use `StateGraph` with `async def` nodes instead; a new Rust service can
use the async builder directly.

## The async API from Rust

In Rust the async graph is the only graph whose nodes are futures. A node is a closure from the state
and an `AsyncContext` to a boxed future, so `async move` blocks and real I/O compose.

```rust
// From examples/async/native_demo.rs (the `async_native` example).
use langgraph_rs::tokio_runtime::{AsyncContext, AsyncStateGraph};
use langgraph_rs::{
    NodeOutput, State, StateSchema, Usage, record_tokens, record_usage, reducers,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct AgentState {
    question: String,
    answer: String,
    trace: Vec<String>,
}

impl State for AgentState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("question")
            .last_value("answer")
            .with_reducer("trace", reducers::append())
    }
}

fn build() -> langgraph_rs::tokio_runtime::AsyncCompiledGraph<AgentState> {
    AsyncStateGraph::<AgentState>::new()
        .add_node(
            "retrieve",
            |state: AgentState, _context: AsyncContext| async move {
                record_usage(
                    Usage::new()
                        .with_model("text-embedding-3-small")
                        .with_input_tokens(64),
                )?;
                Ok(NodeOutput::new()
                    .set("answer", format!("context for `{}`", state.question))
                    .set("trace", json!(["retrieve"])))
            },
        )
        .add_node(
            "generate",
            |state: AgentState, _context: AsyncContext| async move {
                record_tokens(512, 96)?;
                Ok(NodeOutput::new()
                    .set("answer", format!("answer based on: {}", state.answer))
                    .set("trace", json!(["generate"])))
            },
        )
        .add_node(
            "judge",
            |_state: AgentState, _context: AsyncContext| async move {
                record_tokens(32, 4)?;
                Ok(NodeOutput::new().set("trace", json!(["judge"])))
            },
        )
        .add_edge(langgraph_rs::START, "retrieve")
        .add_edge("retrieve", "generate")
        .add_edge("generate", "judge")
        .set_finish_point("judge")
        .compile()
        .expect("graph compiles")
}
```

`invoke` takes only the input and returns the state; `run` takes a `RunConfig` as well and returns a
`RunOutcome` whose `report` carries the per-node usage the example prints.

```rust
// From examples/async/native_demo.rs: `run` returns the state plus the consumption report.
let outcome = graph
    .run(&input, &RunConfig::new())
    .await
    .expect("graph runs");

eprintln!(
    "usage: {} tokens, ${:.6}, {} ms",
    outcome.report.total_tokens(),
    outcome.report.total_cost_usd(),
    outcome.report.total_duration_millis
);
```

The recursion budget is the same 10007 super-steps as the synchronous engine, overridable with
`with_recursion_limit` or the `LANGGRAPH_DEFAULT_RECURSION_LIMIT` environment variable.

## Common pitfalls

| Pitfall | What happens | Fix |
|---|---|---|
| Expecting Python coroutine nodes to overlap on the async builder | The step's futures share one executor task, so the waits add up | Use the sync builder for coroutine nodes, or write the node in Rust |
| Passing `timeout=` to a plain Python function | `compile()` raises `ValueError` | Make the node `async def`, or enforce the deadline at the call site |
| Assuming `idle_timeout` is enforced | The sync engine stores it without watching it | Use `run_timeout`, or await inside an async node |
| Cancelling to stop a run gracefully | The caller sees `CancelledError` and the run is aborted, not drained | Call `RunControl.request_drain` before cancelling |
| Reading the async `with_recursion_limit` doc comment | It claims a budget of 25 | The compiled default is 10007; the comment is stale |
| Reaching for `AsyncStateGraph` for a LangGraph-compatible port | It is not part of LangGraph's API | Keep `StateGraph` with `async def` nodes |

## Next steps

- [Thinking in the Graph API](thinking-in-graph-api.md) — Five decisions that determine how a graph reads
- [Workflows and agents](workflows-and-agents.md) — Six orchestration shapes, each a complete program
- [Overview](../examples/index.md) — Twelve runnable examples covering the documented surface
