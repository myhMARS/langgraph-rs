# Cooperative stop

<p class="subtitle">Stop at a super-step boundary and keep the completed work.</p>

The engine cannot interrupt a node mid-execution (nodes run on worker threads), so stopping is
**cooperative**: it stops at the next superstep boundary, keeps the supersteps already committed,
and the thread can be resumed.

```python
import threading
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stop"}}
outcome = {}

def run():
    try:
        app.invoke({"value": 0}, config, control=control)
        outcome["result"] = "completed"
    except GraphDrained as exc:
        outcome["result"] = f"drained: {exc.reason}"

thread = threading.Thread(target=run)
thread.start()
control.request_drain("user stop")
thread.join()

print(outcome["result"])                 # 'drained: user stop' (or 'completed', depending on timing)
snapshot = app.get_state(config)
print(snapshot.next)                     # where it stopped: ('__start__',) / ('b',) / ()
print(app.invoke(None, config))          # resume to the end: {'value': 2}
```

The three ways to stop:

| Action | Effect |
|---|---|
| `control.request_drain("reason")` | Stops at the boundary, raises `GraphDrained`, **keeps** committed supersteps, resumable |
| Abandoning a stream (`close()` after `stream()`, or `break` inside `astream`) | Same cooperative stop, progress kept |
| `task.cancel()` (cancelling `ainvoke`) | Raises `CancelledError` and **discards** the in-flight superstep (matches LangGraph) |

A node can also stop its own run:

```python
from langgraph_rs.runtime import get_runtime

def node(state):
    ...
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}
```

## Next steps

- [Examples overview](index.md) — the other examples.
