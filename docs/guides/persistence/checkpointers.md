# Checkpointers

<p class="subtitle">Save, inspect and resume a thread's state.</p>

A checkpointer turns a run into something that can be inspected, resumed and rewound. Every
super-step that produced a checkpoint belongs to a thread, and the thread is addressed by
`thread_id`.

## What a checkpoint holds

A checkpoint is one super-step: the channel values, the tasks that are still pending, and the metadata
that links it to its parent.

```mermaid
flowchart TB
    cp["checkpoint<br/>step n"] --> values["channel values<br/>the state after the step"]
    cp --> next["next<br/>tasks still to run"]
    cp --> meta["metadata<br/>source, step, parents, run_id"]
    cp --> writes["writes<br/>what each node emitted"]
    cp -.->|parent_id| parent["checkpoint<br/>step n-1"]
```

`get_state` reads the latest one; `get_state_history` walks the chain through `parent_id`.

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

Every checkpoint is addressable, so a thread can be inspected, replayed or branched from — see
[Time travel](../time-travel.md) for `get_state_history`, replay and fork.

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

## Next steps

- [Stores](stores.md) — Cross-thread key/value memory with namespaces and search
- [Fault tolerance](../fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
- [Memory](../memory.md) — Short-term thread memory versus long-term store memory
