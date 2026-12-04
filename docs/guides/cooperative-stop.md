# Cooperative stop

<p class="subtitle">Stop a run at a super-step boundary and keep what completed.</p>

A node runs to completion — it cannot be interrupted mid-execution. Stopping is therefore
**cooperative**: the engine stops at the next superstep boundary, keeps what already committed, and
leaves the thread resumable.

## Stopping at a boundary, not mid-node

A drain lets the running super-step finish, commits it, and stops before scheduling the next one. An
abort discards the in-flight step.

```mermaid
flowchart LR
    running["super-step running"] --> request{"drain requested?"}
    request -- yes --> finish["finish the current step"]
    finish --> commit["commit the checkpoint"]
    commit --> stop["stop with next set"]
    request -- no --> next["schedule the next step"]
    running -.->|abort| discard["discard the in-flight step"]
```

## Request a drain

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
print(snapshot.next)                     # ('__start__',) / ('b',) / () — where it stopped
print(app.invoke(None, config))          # resume to the end: {'value': 2}
```

`request_drain` can be called from any thread. The drain reason travels on the exception
(`exc.reason`).

## From inside a node

```python
from langgraph_rs.runtime import get_runtime
from langgraph_rs.errors import GraphDrained
import langgraph_rs as lg

def node(state):
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", node)
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

control = lg.RunControl()
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "node-stop"}}
try:
    app.invoke({"value": 0}, config, control=control)
except GraphDrained as exc:
    print("drained:", exc.reason)            # drained: shutdown
print(app.get_state(config).values)          # {'value': 1} — "b" never ran
```

## Abandoning a stream

Dropping a stream is a drain request too: `close()` (or `aclose()`, or a `break` in `astream`) stops
the run at the next boundary instead of letting it continue in the background.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stream-stop"}}

stream = app.stream({"value": 0}, config)
next(iter(stream))
stream.close()          # the worker stops at the next superstep boundary
print(app.get_state(config).next)
```

## What a drain keeps

| Situation | Result |
|---|---|
| Drain before the first superstep | The `source="input"` checkpoint is written, `next == ('__start__',)`, `GraphDrained` raised |
| Drain between supersteps | Committed supersteps kept, `next` points at the unstarted work |
| Drain during a node | The node finishes, its writes are committed, the run stops after it |

## Cancelling an await is different

`task.cancel()` on `ainvoke` raises `CancelledError` and **discards** the in-flight superstep; the node
re-runs on resume. That is LangGraph's behaviour and is pinned by a test. Use a drain for a graceful
stop.

## Rust

```rust
// excerpt: the Rust API is shown here; the Python example above is the runnable one
let control = RunControl::new();
let handle = std::thread::spawn({
    let control = control.clone();
    move || graph.invoke(&state, &config.with_control(control))
});
control.request_drain("user stop");
```

`Error::Drained { reason }` is the error the engine returns; the Python binding maps it to
`GraphDrained`.

## Next steps

- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
- [Channels and reducers](../examples/channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
