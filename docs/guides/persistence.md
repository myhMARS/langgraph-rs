# Persistence and checkpoints

A checkpointer turns a run into something that can be inspected, resumed and rewound. Without one a
graph is stateless: `interrupt()` has nowhere to pause and `get_state` has nothing to read.

## Choosing a saver

| Saver | Where | Notes |
|---|---|---|
| `InMemorySaver` | process memory | Tests and demos; gone when the process exits |
| `SqliteSaver(path)` | one file | `SqliteSaver.from_conn_string(path)` works as a context manager |
| `RedisSaver(url)` | Redis | Shared between processes; `AsyncRedisSaver` for async graphs |
| `PostgresSaver(url)` | Postgres | Shared between processes; `AsyncPostgresSaver` for async graphs |

```python
import langgraph_rs as lg

app = lg.StateGraph({"value": "last_value"})
# … add nodes and edges …
compiled = app.compile(checkpointer=lg.InMemorySaver())
```

## Threads

Every persisted run belongs to a `thread_id`. The same id continues the thread; a new id starts a
fresh one.

```python
config = {"configurable": {"thread_id": "t1"}}
compiled.invoke({"value": 0}, config)
compiled.invoke({"value": 100}, config)       # continues: step numbers keep growing
```

## Reading state

```python
snapshot = compiled.get_state(config)
snapshot.values                 # channel values
snapshot.next                   # what would run next (() when finished)
snapshot.metadata["step"]       # the step that produced this checkpoint
snapshot.config                 # includes the checkpoint_id
snapshot.tasks                  # pending tasks, with per-task result
snapshot.interrupts             # pending interrupts, if paused
```

## History and time travel

`get_state_history` returns the thread newest-first. Pass `limit`, `before=` (a checkpoint id) or a
metadata filter to page through it.

```python
rows = list(compiled.get_state_history(config))
print([(row.metadata["step"], row.values) for row in rows])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

rows = list(compiled.get_state_history(config, limit=2))
```

To branch from an older checkpoint, pass its id back:

```python
row = next(r for r in compiled.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "t1", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(compiled.invoke({"value": 10}, fork))    # a new branch, history keeps both
```

Invoking with the same `checkpoint_id` and **no** input replays from that point instead of branching.

## Editing state

```python
compiled.update_state(config, {"value": 42}, as_node="some_node")
```

`as_node` records which node "produced" the update, which decides the next step. Without it the engine
infers the writer.

## Durability

`invoke(..., durability="sync" | "async" | "exit")` controls when checkpoints are written:

- `"sync"` — every superstep (the default, and what makes pause/resume work).
- `"async"` — written in the background; a crash can lose the newest step.
- `"exit"` — only at the end of the run; no pause/resume in between.

## Interop with LangGraph

- `export_checkpoint` / `import_checkpoint` move a checkpoint as JSON.
- With the `msgpack` feature, `export_checkpoint_msgpack` / `import_checkpoint_msgpack` produce
  LangGraph-compatible bytes.
- `LangGraphSqliteReader` reads LangGraph's SQLite tables and rebuilds pending tasks/interrupts, so an
  interrupted LangGraph thread can be imported and resumed; `LangGraphSqliteSaver` writes in
  LangGraph's table layout.

## See also

- [Interrupts](interrupts.md) — what a paused checkpoint looks like.
- [Examples §6](../examples/index.md) — history and time travel snippets.