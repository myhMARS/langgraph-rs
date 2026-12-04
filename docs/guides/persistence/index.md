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

## Two kinds of memory

A checkpointer keeps the state of one thread across super-steps; a store keeps values that many
threads read, keyed by a namespace.

```mermaid
flowchart TB
    subgraph threads["threads (checkpointer)"]
        t1["thread t1<br/>step 1..n"]
        t2["thread t2<br/>step 1..n"]
    end
    subgraph store["store (namespaces)"]
        ns1["user:ada<br/>preferences"]
        ns2["doc:42<br/>summary"]
    end
    t1 -.->|reads| ns1
    t2 -.->|reads| ns1
    t1 -.->|writes| ns2
```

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

## What a checkpoint holds

Three things travel together: the **channel values** (the graph state), the **pending tasks** (what the
next super-step will run), and **metadata** (step, source, parents, timestamp). Resuming loads the
values and executes the pending tasks, so a checkpoint is a complete description of where a run
stopped.

`get_state` on a thread that never ran returns an empty snapshot rather than an error:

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

## Threads are independent

The `thread_id` is the unit of persistence: the same id continues, a different id starts clean.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

first = {"configurable": {"thread_id": "t1"}}
second = {"configurable": {"thread_id": "t2"}}
app.invoke({"v": 0}, first)
app.invoke({"v": 100}, second)
print(app.get_state(first).values, app.get_state(second).values)   # {'v': 1} {'v': 101}
```

## You need a checkpointer to resume

A run can *pause* without one — `interrupt()` still returns its payload — but there is nothing to
come back to, so `Command(resume=...)` refuses to start:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # no checkpointer
print(app.invoke({"answer": None}))                    # pauses, returns __interrupt__

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

## Choosing a layer

| You need | Layer |
|---|---|
| Resume a run after a crash | Checkpointer |
| Show progress, inspect history, fork | Checkpointer |
| Facts shared across threads | Store |
| Neither (a pure function) | Nothing — compile without both |

## Next steps

- [Checkpointers](checkpointers.md) — Save, inspect and resume a thread's state
- [Stores](stores.md) — Cross-thread key/value memory with namespaces and search
- [Fault tolerance](../fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
