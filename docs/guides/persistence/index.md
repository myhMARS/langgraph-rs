# Persistence

<p class="subtitle">Checkpoints for a thread, stores for data that outlives it.</p>

Persistence has two layers: **checkpointers** save a thread's state so a run can be resumed or
inspected, and **stores** save application data across threads. Compile with one, the other, or both.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),   # per-thread state
    store=lg.InMemoryStore(),          # cross-thread data
)
```

| Layer | Holds | Page |
|---|---|---|
| Checkpointer | The graph state of one thread, per super-step | [Checkpointers](checkpointers.md) |
| Store | Key/value documents shared across threads | [Stores](stores.md) |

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

## Next steps

- [Checkpointers](checkpointers.md) — threads, `get_state`, durability and LangGraph interop.
- [Stores](stores.md) — cross-thread memory.
- [Time travel](../time-travel.md) — replay and fork from checkpoints.
