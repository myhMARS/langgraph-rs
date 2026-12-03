# Examples

<p class="subtitle">Ten runnable examples covering the whole surface.</p>

<div class="grid cards" markdown>

-   __1. Minimal state graph__

    ---

    A graph with one node, one edge and a typed channel.

    [:octicons-arrow-right-24: Read](#1-minimal-state-graph)

-   __2. Channels and reducers__

    ---

    `last_value`, custom reducers, and unwritten-channel defaults.

    [:octicons-arrow-right-24: Read](#2-channels-and-reducers)

-   __3. Conditional routing__

    ---

    A router that loops until a condition holds.

    [:octicons-arrow-right-24: Read](#3-conditional-routing-a-loop)

-   __4. Interrupts__

    ---

    Pause inside a node, inspect the state, resume with an answer.

    [:octicons-arrow-right-24: Read](#4-interrupts-human-in-the-loop)

-   __5. Streaming__

    ---

    `values`, `updates` and `custom` chunks from one run.

    [:octicons-arrow-right-24: Read](#5-streaming)

-   __6. Checkpoints and time travel__

    ---

    Replay a thread and fork it from an earlier step.

    [:octicons-arrow-right-24: Read](#6-checkpoints-and-time-travel)

-   __7. Parallelism and `Send`__

    ---

    Two nodes in one super-step, then a per-item fan-out.

    [:octicons-arrow-right-24: Read](#7-parallelism-and-send-fan-out)

-   __8. Memory__

    ---

    Cross-thread facts in a store.

    [:octicons-arrow-right-24: Read](#8-memory-store)

-   __9. Async nodes__

    ---

    Awaiting nodes and running super-steps concurrently.

    [:octicons-arrow-right-24: Read](#9-async-nodes)

-   __10. Cooperative stop__

    ---

    Stop at a super-step boundary and keep what completed.

    [:octicons-arrow-right-24: Read](#10-cooperative-stop)

</div>

Every snippet below is self-contained and was run against a release build; the comment after each
`print` is the actual output.

The repository's [`examples/`](https://github.com/myhMARS/langgraph-rs/tree/master/examples)
directory has the longer form: for each feature, the **LangGraph reference implementation**, the
**Python-binding implementation**, and the **native Rust implementation**, plus a comparison
script that asserts the three agree.

## 1. Minimal state graph

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## 2. Channels and reducers

`"append"` appends each write to a list; a Python function works as a reducer too.

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
print(graph.compile().invoke({"items": ["a"]}))  # {'items': ['a', 'b']}

# The TypedDict + Annotated form works as well
class State(TypedDict, total=False):
    total: Annotated[int, operator.add]

g2 = lg.StateGraph(State)
g2.add_node("n", lambda state: {"total": 5})
g2.add_edge(lg.START, "n")
g2.add_edge("n", lg.END)
print(g2.compile().invoke({"total": 10}))        # {'total': 15}
```

## 3. Conditional routing (a loop)

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges(
    "a", lambda state: "stop" if state["n"] >= 2 else "a"
)
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

## 4. Interrupts (human-in-the-loop)

The value passed to `interrupt()` lands in `__interrupt__`. On resume, `Command(resume=...)`'s value
is what `interrupt()` returns, and the node **re-runs from the top** — so side effects must be
idempotent.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "ex"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

## 5. Streaming

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

Inside a node, `lg.custom(...)` emits custom events (consumed with `stream_mode="custom"`);
`stream_mode="messages"` emits model tokens.

## 6. Checkpoints and time travel

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

# History is newest-first; metadata["step"] is the step that produced the row.
print([(row.metadata["step"], row.values) for row in app.get_state_history(config)])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

# Fork from a checkpoint: take its id and pass it back with a new input.
row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "h", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(app.invoke({"value": 10}, fork))            # {'value': 11}
```

## 7. Parallelism and `Send` fan-out

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

Each `Send` task runs in parallel and the writes merge through the reducer;
`stream_mode="tasks"` reports the start and end of every task.

## 8. Memory (store)

```python
import langgraph_rs as lg

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = lg.StateGraph({"hit": "last_value"})
graph.add_node("n", use_store)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"hit": 0}))                     # {'hit': 1}
```

Inside a node you can also `from langgraph_rs.config import get_store` (it returns `None` when no
store is configured). `runtime.store` implements the `BaseStore` protocol (`batch`, `abatch`,
`isinstance`).

## 9. Async nodes

```python
import asyncio
import langgraph_rs as lg

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("n", slow)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))     # {'value': 1}

async def main():
    return [c async for c in app.astream({"value": 0}, stream_mode="updates")]

print(asyncio.run(main()))                        # [{'n': {'value': 1}}]
```

`async` nodes work on `StateGraph`; `AsyncStateGraph` is an extra builder this extension provides
(its `astream` is collected rather than incremental — see [Compatibility](../compatibility.md)).

## 10. Cooperative stop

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