# Checkpointers

<p class="subtitle">Save, inspect and resume a thread's state.</p>

A checkpointer turns a run into something that can be inspected, resumed and rewound. Every
super-step that produces a checkpoint belongs to a thread, and the thread is addressed by
`thread_id`. The checkpointer itself is a port — `put`, `get`, `latest`, `history`, `prune_thread`,
`delete_thread`, `copy_thread` — with four bundled implementations behind feature flags.

## What a checkpoint holds

A checkpoint is one super-step recorded as a document: the channel values, the tasks that are still
pending, the metadata that links it to its parent, and the writes each task produced.

<figure class="dg">
--8<-- "snippets/diagrams/cp-anatomy.svg"
<figcaption><strong>Figure 1.</strong> One checkpoint records the merged values, the pending tasks, the step metadata and the writes; <code>parent_id</code> stitches the documents into a chain.</figcaption>
</figure>

The four left-hand parts are what makes a checkpoint sufficient to resume. `values` is the state
after the merge, `next` is the work the following super-step would run, `metadata` carries `step`,
`source` and `parents`, and `writes` records what each task emitted in the step that produced the
checkpoint. The Rust struct adds the bookkeeping the engine needs: per-channel versions, the versions
each node has seen, pending writes replayed after an interrupt, and deferred tasks.

`source` names why the row exists: `input` for the seeded state, `loop` for a super-step, `update`
for a state edit. `step` counts super-steps and starts at `-1` for the input checkpoint.

## Threads

Every persisted run belongs to a thread. The same id continues the thread; a new id starts a fresh
chain, with the store still shared.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "t1"}}
compiled.invoke({"value": 0}, config)
compiled.invoke({"value": 100}, config)       # continues: step numbers keep growing

steps = [row.metadata["step"] for row in compiled.get_state_history(config)]
print(steps)                                   # [4, 3, 2, 1, 0, -1]
```

Two invocations leave six rows: three for the first run (input, step, final) and three for the
second. The second invocation started at step 2, which is why the newest step is `4` and not `1`.

A graph compiled with a checkpointer requires a thread at run time. Without one the engine raises
`ValueError: Checkpointer requires one or more of the following 'configurable' keys: thread_id,
checkpoint_ns, checkpoint_id` instead of dropping the writes silently.

## Reading state

`get_state` returns the newest checkpoint as a `StateSnapshot`: the values, the pending nodes, the
step metadata, the checkpoint id, the tasks and the interrupts.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "read"}}
compiled.invoke({"value": 0}, config)

snapshot = compiled.get_state(config)
print(snapshot.values)                  # {'value': 1}
print(snapshot.next)                    # ()  — nothing is pending
print(snapshot.metadata["step"])        # 1
print(snapshot.metadata["source"])      # loop
print(snapshot.config["configurable"]["checkpoint_id"])
print(snapshot.tasks)                   # ()  — no task is pending
print(snapshot.interrupts)              # ()  — the run did not pause
```

`snapshot.next` is the useful field after a pause: it lists the nodes the next invocation would run.
`snapshot.tasks` lists their task records, including the siblings that finished before an interrupt.
`snapshot.interrupts` holds the `Interrupt` payloads; a static `interrupt_before` breakpoint sets
`snapshot.interrupted` and leaves this tuple empty.

A thread that never ran has no checkpoint, and the Python shim returns an empty snapshot rather than
an error:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

snapshot = app.get_state({"configurable": {"thread_id": "never-used"}})
print(snapshot.values, snapshot.next)      # {} ()
```

## History and paging

`get_state_history` walks the chain through `parent_id` and returns every row, newest first. `limit`
caps the page and `before` starts below a given checkpoint id, which keeps a long thread from being
materialised at once.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "page"}}
app.invoke({"value": 0}, config)

page = list(app.get_state_history(config, limit=2))
print([row.metadata["step"] for row in page])                 # [1, 0]

older = list(app.get_state_history(
    config, before=page[-1].config["configurable"]["checkpoint_id"]
))
print([row.metadata["step"] for row in older])               # [-1]
```

`before` is exclusive: the row it names is not part of the result. The full timeline — replay, fork,
branch inspection — is the subject of [Time travel](../time-travel.md).

## Editing state

`update_state` writes a new checkpoint instead of continuing the run. It takes the values and an
optional `as_node`, which names the node that "produced" the write and therefore decides which edges
are scheduled next.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "edit"}}
compiled.invoke({"value": 0}, config)

compiled.update_state(config, {"value": 42}, as_node="inc")
snapshot = compiled.get_state(config)
print(snapshot.values, snapshot.metadata["source"])   # {'value': 42} update
```

The edit appends a checkpoint with `source="update"`; earlier checkpoints stay in the history. Without
`as_node` the engine infers the writer from the previous step, and on a finished thread the new
checkpoint has an empty `next`.

## Durability: what survives a crash

Durability decides how many checkpoints a run writes, and therefore what a crash can lose.

| Value | Writes | A hard crash loses | Choose when |
|---|---|---|---|
| `"sync"` | After every super-step | The super-step in progress | Resuming from the newest step must be possible |
| `"async"` | Queued to one background writer in super-step order; the queue is flushed when the run finishes or pauses | The steps still queued | Write latency matters more than the newest step |
| `"exit"` | The input, interrupt and final checkpoints | Everything between them | The thread is a run log, not a cursor |

`"async"` is the engine default. The background writer exists for savers that can block — an
in-memory saver is written inline, so a short run pays nothing for the queue.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "durable"}}

print(compiled.invoke({"value": 0}, config, durability="sync"))   # {'value': 1}
print(len(list(compiled.get_state_history(config))))              # 3: input, step, final
```

The same run with `durability="exit"` leaves one row. Process lifetime is a separate axis: an
in-memory saver loses every thread when the process exits, while a file or server-backed saver keeps
them.

## Choosing a saver

The four savers differ by where the rows live and which cargo feature compiles them in.

<figure class="dg">
--8<-- "snippets/diagrams/cp-savers.svg"
<figcaption><strong>Figure 2.</strong> <code>InMemorySaver</code> is always available; the SQLite, Redis and Postgres savers, their async twins and the msgpack codec are feature-gated.</figcaption>
</figure>

| Saver | Storage | Feature | Choose when |
|---|---|---|---|
| `InMemorySaver` | Process memory | none | Tests, notebooks and single-process demos |
| `SqliteSaver` | One file | `sqlite` (`sqlite-bundled` links the library) | One host, durable across restarts, no server |
| `RedisSaver` | Redis | `redis` | Several processes share threads and latency matters |
| `PostgresSaver` | Postgres table | `postgres` | Several processes share threads and rows need SQL access |

```python
import tempfile, os
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

with tempfile.TemporaryDirectory() as folder:
    saver = lg.SqliteSaver(os.path.join(folder, "threads.sqlite"))
    app = graph.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "file"}}
    app.invoke({"value": 0}, config)
    print(app.get_state(config).values)     # {'value': 1}
    saver.close()
```

`SqliteSaver.in_memory()` opens a private in-memory database, and `SqliteSaver.from_conn_string(path)`
is the LangGraph spelling of the constructor. Under the `async` feature the savers gain an
`AsyncCheckpointer` twin (`AsyncInMemorySaver`, `AsyncSqliteSaver` and the native async Redis and
Postgres savers) plus `BlockingSaver`, which adapts a blocking saver for an async graph by running
persistence on a two-thread runtime.

## LangGraph interop

- `export_checkpoint(thread)` returns a JSON document with `checkpoint`, `config`, `metadata`,
  `parent_config`, `pending_writes` and `deferred`.
- `import_checkpoint(thread, document)` writes that document back as a thread.
- With the `msgpack` feature, `export_checkpoint_msgpack` and `import_checkpoint_msgpack` produce and
  read LangGraph's byte encoding.
- `LangGraphSqliteReader` reads LangGraph's own tables and rebuilds pending tasks and interrupts, so an
  interrupted LangGraph thread can be imported and resumed; `LangGraphSqliteSaver` writes in
  LangGraph's table layout.

The conversion is JSON-level. The module documentation warns that direct database interoperability
with LangGraph's msgpack serializer is not guaranteed, so threads move as documents rather than by
sharing a table.

## From Rust

The Rust API keeps the same checkpoint, but `invoke` takes the whole state and `get_state` returns an
`Option<StateSnapshot>`, so continuing a thread means reading the latest values first.

```rust
// excerpt: examples/checkpointing/native_demo.rs
use std::sync::Arc;

use langgraph_rs::{InMemorySaver, NodeOutput, RunConfig, START, StateGraph};
use serde_json::{Value, json};

fn build() -> langgraph_rs::CompiledGraph<langgraph_rs::JsonState> {
    use langgraph_rs::{CompileOptions, JsonState, StateSchema};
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

Reading, editing and paging look like the Python calls with the thread passed as a string:

```rust
// excerpt: examples/checkpointing/native_demo.rs
let config = RunConfig::new().with_thread(thread);
let input = graph
    .get_state(thread)
    .expect("state reads")
    .map(|snapshot| snapshot.values)
    .unwrap_or_default();
graph
    .update_state(thread, [("count", json!(42))], None)
    .expect("state updates");
let history = graph.get_state_history(thread).expect("history reads");
```

`update_state` takes `Option<&str>` for `as_node`; `None` infers the writer, exactly like the Python
default. Thread administration is available as `threads`, `prune_thread`, `delete_thread` and
`copy_thread` on the same compiled graph.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| The run raises the `'configurable' keys` error | A checkpointer is attached but the run has no thread | Pass `thread_id` (or a namespace, or a checkpoint id) |
| `snapshot.next` is `()` after a pause | The pause was a static breakpoint on the last node | Read `snapshot.interrupted`; continue with a new invocation |
| History is missing the newest step | `durability="async"` still had rows queued | Finish or pause the run, then read the history |
| Every restart starts from scratch | `InMemorySaver` was used in a long-lived service | Move to a file or server-backed saver |
| `update_state` schedules unexpected work | `as_node` named a node whose edges do not match the edit | Name the node that should own the write, or pass `None` |
| Two processes see different threads | Each process built its own `InMemorySaver` | Share one saver instance or one backend |
| A resumed thread re-runs a finished node | The checkpoint predates the node's writes | Resume from the newest checkpoint, not an older id |

## Next steps

- [Stores](stores.md) — Cross-thread key/value memory with namespaces and search
- [Memory](../memory.md) — Short-term thread memory versus long-term store memory
- [Time travel](../time-travel.md) — Inspect a thread's history, replay from a checkpoint, or fork it
