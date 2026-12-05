# Quickstart

<p class="subtitle">Build a counter graph that loops until it reaches a target.</p>

A quickstart is one graph, built from nothing, in the order the API expects: a state, a node, the
edges that decide what runs next, then a compile and a run. This page builds the same counter graph
twice — once with the Rust crate and once with the Python bindings — and shows the output of every
step.

Both finished programs are short: a state, one node and one router. The rest of this page explains
why those lines behave the way they do.

## The graph we build

The graph holds one channel, runs one node, and uses a router to decide when to stop. It is the
smallest shape that still exercises state, a write, a conditional edge and both sentinels.

<figure class="dg">
--8<-- "snippets/diagrams/quickstart-first-graph.svg"
<figcaption><strong>Figure 1.</strong> <code>START</code> enters <code>increment</code>, and the router either returns to that node or finishes the run at <code>END</code>.</figcaption>
</figure>

Three things move in that picture, and each one is a separate declaration. `START` is a sentinel,
not a node: an edge from it marks the entry point. `increment` is the only node, and it does one
thing — increments the `value` channel by one. The router is not a node either: it reads the merged
state after each pass and returns either the name of the next node or `END`. The loop exists for
exactly as long as the router keeps naming `increment`.

| Piece | Python | Rust | Role |
|---|---|---|---|
| State | `StateGraph({...})` | a `State` impl | one channel, `value`, merged last-write-wins |
| Node | `add_node` | `add_node` | `value = value + 1`, returned as a write |
| Entry | `add_edge(START, …)` | `set_entry_point` | the node that runs first |
| Router | `add_conditional_edges` | `add_conditional_edges` | read `value`, return `increment` or `END` |

## Before starting

Both paths need Rust 1.85 or newer (edition 2024) and a C toolchain. The Python path additionally
needs Python 3.12 or newer with `langchain-core` installed; [Installation](installation.md) covers
the full requirement list and the feature matrix.

A Rust program adds the crate and `serde`:

```toml
[dependencies]
langgraph-rs = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

A Python session imports the assembled package, which is a release build of the extension plus its
shim:

```powershell
cargo build --release --features "python python-async"
python python/build_package.py --release
$env:PYTHONPATH = "<repo>\target\python"
```

[Installation](installation.md) runs the same two commands with every backend feature enabled, for
programs that need SQLite, Redis, Postgres or the MessagePack codec.

!!! note "The Python column needs the assembled package"

    `target/python` is the directory to import from, not `python/`. The source tree holds the shim
    without the extension, and the import fails with a message naming the missing native module.

## Choose a path

The two columns below are the same graph, not two variants of it. Read the one that matches the
delivery target; the output blocks are identical.

| The program is | Follow | Why |
|---|---|---|
| A Rust binary, service or library | the Rust snippets | links the engine directly, with no interpreter in the loop |
| A Python agent, script or notebook | the Python snippets | the bindings expose the same graph over PyO3 |
| An existing LangGraph program | the Python snippets | the graph object is the same; only the imports change |

## 1. Declare the state and one node

State is declared first, because the node writes into it. In Python the state is a mapping from
channel name to merge policy; `last_value` keeps the newest write and rejects a second write in the
same super-step.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 1}
```

In Rust the same state is a struct whose `State::schema` declares the channels, and the node is a
closure that returns `NodeOutput` — the writes, not a mutated state:

```rust
// examples/quickstart/docs_snippet.rs — the state type and its schema.
#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}
```

```rust
// examples/checkpointing/native_demo.rs — one node, an edge from START, and a finish point.
let graph = StateGraph::<Counter>::new()
    .add_node("increment", |state: &Counter| {
        Ok(NodeOutput::new().set("value", state.value + 1))
    })
    .add_edge(START, "increment")
    .set_finish_point("increment");
```

The builder chain is inert until it is compiled; step 3 attaches a saver and compiles it. The
output of step 1 is `{'value': 1}` because the run has one pass: `START` schedules `increment`, the
node writes `1`, and the edge to `END` leaves nothing scheduled.

## 2. Route back to the node

A loop is an edge that points backwards, and a conditional edge is the safe way to write one: the
router reads the merged state and decides. Replace the edge to `END` with a router that returns
`increment` while `value` is below three.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 3}
```

```rust
// examples/quickstart/docs_snippet.rs — the same router, written as Route::node / Route::end.
let graph = StateGraph::<Counter>::new()
    .add_node("increment", |state: &Counter| {
        Ok(NodeOutput::new().set("value", state.value + 1))
    })
    .set_entry_point("increment")
    .add_conditional_edges("increment", |state: &Counter| {
        Ok(if state.value < 3 {
            Route::node("increment")
        } else {
            Route::end()
        })
    });
```

Two details make the loop terminate. The router runs **after** the write has been merged, so it sees
`3` on the third pass and returns `END`; and `Route::end()` is an empty route, which schedules
nothing. The output changes from `{'value': 1}` to `{'value': 3}` — the same node ran three times,
in three super-steps.

## 3. Persist the run on a thread

A checkpointer turns a run into a resumable thread: every super-step is stored, and the thread id
selects which history is read and written. Compiling with `InMemorySaver` is enough to make
`get_state` and `resume` meaningful.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "counter"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"value": 0}, config))          # {'value': 3}
```

```rust
// examples/checkpointing/native_demo.rs — compile_with takes the saver, the run config takes the thread.
let app = graph
    .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
    .unwrap();

let output = app
    .invoke(&Counter::default(), &RunConfig::new().with_thread("counter"))
    .unwrap();
```

In Rust the chain from step 2 ends in `compile_with` instead of `compile`, and the thread travels
through `RunConfig` rather than a Python-style `config` dict.

The output is unchanged — `{'value': 3}` — because a saver records the run instead of altering it.
The difference appears in the next step: the thread now holds a history, and the snapshot at the end
of it carries the merged state plus the work still pending.

## 4. Read the checkpoint history

A snapshot is the state of a thread at one checkpoint: the merged values, the tasks that are still
scheduled, and the step number. The history is every snapshot for that thread, newest first.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "counter"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"value": 0}, config)

snapshot = app.get_state(config)
print(snapshot.values)        # {'value': 3}
print(snapshot.next)          # ()
print([row.metadata["step"] for row in app.get_state_history(config)])   # [3, 2, 1, 0, -1]
```

```rust
// examples/checkpointing/native_demo.rs — the latest snapshot, then the whole history.
let latest = app.get_state("counter").unwrap().unwrap();
assert_eq!(latest.values.value, 3);

for snapshot in app.get_state_history("counter").unwrap() {
    println!("step {}: value {}", snapshot.step, snapshot.values.value);
}
```

Empty `next` means nothing is pending, so the thread finished; the newest snapshot is what
`get_state` returns, and the history walks back from it to the seeded input. Five snapshots appear
for three passes: the input is checkpointed before the first node runs, the entry tasks get their
own checkpoint, and each pass is checkpointed as it finishes.

## What happens on each pass

One invocation seeds the channels, then repeats a super-step until the router schedules nothing.
Every pass of this graph is the same sequence of stages, and only the value changes.

<figure class="dg">
--8<-- "snippets/diagrams/quickstart-run-trace.svg"
<figcaption><strong>Figure 2.</strong> One invocation, three super-steps: each pass runs <code>increment</code> once and routes on the value it wrote, and the third pass schedules nothing.</figcaption>
</figure>

| Pass | The node writes | The router reads | Scheduled next |
|---|---|---|---|
| 1 | `value = 1` | `1 < 3` | `increment` |
| 2 | `value = 2` | `2 < 3` | `increment` |
| 3 | `value = 3` | `3 < 3` is false | nothing, so the run ends |

Streaming shows the same structure one chunk at a time: `stream_mode="updates"` emits the write of
each node as the super-step that produced it finishes.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
for chunk in app.stream({"value": 0}, stream_mode="updates"):
    print(chunk)
# {'increment': {'value': 1}}
# {'increment': {'value': 2}}
# {'increment': {'value': 3}}
```

The super-step is the unit the recursion limit counts, the unit a checkpoint records, and the unit an
interrupt pauses. A loop of ten nodes that cycles five times therefore costs five steps per lap, not
fifty; [Architecture](../architecture.md) gives the stage-by-stage account of one iteration.

## The complete program

The Python column, assembled into one file:

```python title="Python"
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"value": 0}))
# {'value': 3}
```

The Rust column is `examples/quickstart/docs_snippet.rs`, included verbatim. It is a declared
`[[example]]` target, so the page cannot drift from code that compiles:

```rust title="examples/quickstart/docs_snippet.rs"
--8<-- "examples/quickstart/docs_snippet.rs"
```

```bash
cargo run --example docs_quickstart
# {"value": 3}
```

Switching an existing LangGraph program is an import-only change:

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| The loop never ends | the router always returns the node name | add the terminating branch, or set `recursion_limit` to fail early |
| `InvalidUpdateError` in Python, `Error::ConcurrentUpdate` in Rust | two writes to one `last_value` channel in one super-step | declare a reducer for that channel instead of `last_value` |
| The first pass sees the input, later passes do not | the router read the input instead of the merged state | route on the channel the node writes |
| `{'value': 1}` instead of `{'value': 3}` | the conditional edge was replaced by an edge to `END` | keep one conditional edge from the node |
| `next` is not empty after `invoke` | the run paused on an interrupt, or the router scheduled work | inspect `snapshot.tasks` and the interrupt payload |
| `graph.get_state` returns `None` | the graph was compiled without a checkpointer | compile with `checkpointer=InMemorySaver()` and pass a thread id |

## Next steps

- [Architecture](../architecture.md) — Module map, the super-step algorithm and the checkpoint model
- [Overview](../guides/graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](../guides/graph-api/checklist.md) — The decisions a working graph needs, as a checklist
