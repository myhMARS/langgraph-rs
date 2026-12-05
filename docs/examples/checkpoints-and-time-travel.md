# Checkpoints and time travel

<p class="subtitle">Replay a thread and fork it from an earlier step.</p>

A checkpointer saves the state of every super-step under a thread id. That saved history is what makes
time travel possible: a thread can be inspected step by step, replayed from an older checkpoint, or
forked with a different input while the original rows stay where they are.

## The problem

The graph increments one value. Compiled with an in-memory saver and invoked on a fixed `thread_id`,
it leaves a short history behind. Two operations are then interesting: reading that history newest
first, and running again from an older row to see a different outcome on the same thread.

<figure class="dg">
--8<-- "snippets/diagrams/ex-checkpoint-timeline.svg"
<figcaption><strong>Figure 1.</strong> Each super-step writes a checkpoint under the thread id; history lists the newest row first, and an older checkpoint id forks a new branch without touching the existing rows.</figcaption>
</figure>

The thread is the unit of persistence, so the same graph invoked twice on one `thread_id` continues the
same run, while a second `thread_id` starts from nothing. A checkpoint carries the channel values, the
tasks that are still scheduled, and the ids that link it to its parent.

## The program

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

rows = [(row["metadata"]["step"], row["values"]) for row in app.get_state_history(config)]
print(rows)

old = list(app.get_state_history(config))[1]
fork = {
    "configurable": {
        "thread_id": "h",
        "checkpoint_id": old["config"]["configurable"]["checkpoint_id"],
    }
}
print(app.invoke({"value": 10}, fork))

snapshot = app.get_state(config)
print(snapshot["values"], snapshot["next"])
```

```text
[(1, {'value': 1}), (0, {'value': 0}), (-1, {})]
{'value': 11}
{'value': 11} ()
```

Three rows appear for one run: step `1` holds the state after the node, step `0` holds the state that
was seeded from the input, and step `-1` is the empty checkpoint a thread starts from. The fork passes
the older `checkpoint_id` together with the thread id, so the run restarts from `{'value': 0}` with
`10` merged over it and produces `11`. The final `next` is empty, which is how a finished thread
reports that nothing is scheduled.

## Writing state without running a node

`update_state` writes a checkpoint directly. That is the tool for correcting a value, re-routing a
paused thread, or seeding a state a node cannot produce.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
thread = "t-1"
print(app.invoke({"count": 0}, thread_id=thread))
print(app.invoke({"count": 41}, thread_id=thread))

app.update_state(thread, {"count": 7})
snapshot = app.get_state(thread)
print(snapshot["values"], snapshot["next"])

print(app.invoke(None, thread_id=thread))
print(len(list(app.get_state_history(thread))))
```

```text
{'count': 1}
{'count': 42}
{'count': 7} ()
{'count': 7}
7
```

The second `invoke` reads the thread's latest checkpoint first, so `count: 41` is a partial write over
the stored state and the node increments it to `42`. `update_state` adds a checkpoint without running a
node, and because it schedules nothing, `next` is empty and `invoke(None, …)` returns the stored state
without running the node a third time.

## The same graph in Rust

The native API exposes the same checkpointer, the same history and the same `update_state`; the visible
difference is that `invoke` takes the whole state, so continuing a thread means reading the latest
snapshot first.

```rust
// examples/checkpointing/native_demo.rs — the same thread against the native API.
use std::sync::Arc;

use langgraph_rs::{CompileOptions, InMemorySaver, NodeOutput, RunConfig, START, StateGraph};
use serde_json::{Value, json};

fn build() -> langgraph_rs::CompiledGraph<langgraph_rs::JsonState> {
    use langgraph_rs::{JsonState, StateSchema};
    StateGraph::<JsonState>::with_schema(
        StateSchema::dynamic().with_reducer("log", langgraph_rs::reducers::append()),
    )
    .add_node("increment", |state: &JsonState| {
        let count: i64 = state.get_as("count").unwrap_or_default();
        Ok(NodeOutput::new()
            .set("count", count + 1)
            .set("log", json!([format!("count={}", count + 1)])))
    })
    .add_edge(START, "increment")
    .set_finish_point("increment")
    .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
    .expect("graph compiles")
}
```

The same file continues with `graph.get_state(thread)`, then `graph.update_state(thread, …)` with the
count set to `42`, then `graph.get_state_history(thread)`. The Python binding papers over the
difference by merging a partial input over the stored state, which is the behaviour a LangGraph
program expects.

## Why it works

| Call | What it does | What it needs |
|---|---|---|
| `compile(checkpointer=…)` | Attaches a saver to the compiled graph | A thread id at run time |
| `invoke(input, config)` | Runs, and saves a checkpoint per super-step | `thread_id` in `configurable` |
| `get_state(config)` | Reads the latest snapshot for the thread | A saver |
| `get_state_history(config)` | Iterates the snapshots, newest first | A saver |
| `update_state(thread, updates)` | Writes a checkpoint without running nodes | A saver |
| `invoke(input, fork_config)` | Runs from the checkpoint named by `checkpoint_id` | A checkpoint id from history |

1. The first `invoke` writes the input checkpoint at step `0` and the result checkpoint at step `1`.
2. History walks those rows from newest to oldest, and `metadata["step"]` names the super-step that
   produced each row.
3. The fork reuses the thread id but names an older checkpoint, so the run starts from the stored
   values and merges the new input over them.
4. The original rows stay readable, which is why a fork is a branch rather than a rollback.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A checkpointer without `thread_id` | The run fails with a message naming `thread_id`, `checkpoint_ns` and `checkpoint_id` | Put `thread_id` in the config of every call |
| Treating `get_state_history` as a list | It is a generator: indexing raises `TypeError` | Wrap it in `list(…)` or take `next(…)` |
| Assuming step numbers start at `1` | The input checkpoint is step `0` and the empty one is `-1` | Read `metadata["step"]`, do not recompute it |
| Expecting `update_state` to run a node | It records a checkpoint and schedules nothing, so `next` is empty | Follow it with an `invoke` if the work still has to run |
| Mutating the snapshot in place | Snapshots are copies of the stored state | Write through `update_state`, not through the snapshot |
| Forking without a `checkpoint_id` | The run continues from the latest checkpoint instead of the chosen one | Take the id from the history row |

## Next steps

- [Memory and stores](memory-store.md) — Facts that outlive the thread
- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
