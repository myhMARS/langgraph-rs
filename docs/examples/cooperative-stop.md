# Stop a run early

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

## The graph

```mermaid
flowchart LR
    start(["START"]) --> one["first step"]
    one --> two["second step"]
    two --> three["third step"]
    three --> finish(["END"])
    two -.->|"drain requested here"| boundary["stop after this super-step"]
```

## What it demonstrates

- A drain request is honoured at the next super-step boundary, not inside a running node.
- Super-steps already committed stay on the thread, so nothing has to be redone.
- The run ends with `GraphDrained`, which carries the reason the caller gave.

## Variations

Resume the same thread afterwards and it continues from the boundary instead of the beginning. A
drain requested inside a node is honoured after that node's super-step commits, so its writes are
kept and `next` points at the work that did not run.

## Next steps

- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
