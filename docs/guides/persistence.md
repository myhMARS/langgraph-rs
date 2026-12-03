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

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

compiled = graph.compile(checkpointer=lg.InMemorySaver())
print(compiled.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))   # {'value': 1}
```

## Threads

Every persisted run belongs to a `thread_id`. The same id continues the thread; a new id starts a
fresh one.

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
print(steps)                                   # e.g. [3, 2, 1, 0, -1]
```

## Reading state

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
print(snapshot.next)                    # ()  — the run finished
print(snapshot.metadata["step"])        # 0
print(snapshot.config["configurable"]["checkpoint_id"])
print(snapshot.tasks)                   # [] when nothing is pending
print(snapshot.interrupts)              # () unless the run is paused
```

## History and time travel

`get_state_history` returns the thread newest-first. Pass `limit`, `before=` (a checkpoint id) or a
metadata filter to page through it.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "history"}}
compiled.invoke({"value": 0}, config)

print([(row.metadata["step"], row.values) for row in compiled.get_state_history(config)])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

print([row.metadata["step"] for row in compiled.get_state_history(config, limit=2)])
# [1, 0]
```

To branch from an older checkpoint, pass its id back with a new input:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "fork"}}
compiled.invoke({"value": 0}, config)

row = next(r for r in compiled.get_state_history(config) if r.metadata["step"] == 0)
checkpoint_id = row.config["configurable"]["checkpoint_id"]
fork = {"configurable": {"thread_id": "fork", "checkpoint_id": checkpoint_id}}
print(compiled.invoke({"value": 10}, fork))      # {'value': 11}
print(len(list(compiled.get_state_history(config))))   # both branches are kept
```

Invoking with the same `checkpoint_id` and **no** input replays from that point instead of branching.

## Editing state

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
print(compiled.get_state(config).values)        # {'value': 42}
```

`as_node` records which node "produced" the update, which decides the next step. Without it the engine
infers the writer.

## Durability

`invoke(..., durability="sync" | "async" | "exit")` controls when checkpoints are written:

- `"sync"` — every superstep (the default, and what makes pause/resume work).
- `"async"` — written in the background; a crash can lose the newest step.
- `"exit"` — only at the end of the run; no pause/resume in between.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "durable"}}

print(compiled.invoke({"value": 0}, config, durability="sync"))   # {'value': 1}
print(len(list(compiled.get_state_history(config))))              # 3 rows: input, step, write
```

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