# Test

<p class="subtitle">Testing nodes, graphs, checkpoints, interrupts and failures.</p>

A graph is ordinary code: nodes are functions, `invoke` is deterministic, and a checkpointer runs in
memory. That makes most of a graph testable without a server, a model or a file.

## Three levels worth testing

A graph is testable at three levels, and the cheaper ones catch most mistakes.

```mermaid
flowchart LR
    unit["a node as a function<br/>no graph"] --> end_to_end["the graph end to end<br/>invoke is deterministic"]
    end_to_end --> persisted["behaviour with a checkpointer<br/>pause, resume, history"]
    unit --> fast["fast, no I/O"]
    end_to_end --> medium["seconds, in memory"]
    persisted --> slow["needs a thread id<br/>still in memory"]
```

## Test nodes as functions

A node is a pure function of the state. Call it directly; no graph is needed.

```python
import langgraph_rs as lg

def increment(state):
    return {"count": state["count"] + 1}

print(increment({"count": 1}))       # {'count': 2}
```

State that comes from a model or a tool should be passed in as a value, so the node stays a function of
its input.

## Test the graph end to end

`invoke` is deterministic: the same input produces the same output, and a second call starts from the
same state.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"count": 0}))      # {'count': 1}
print(app.invoke({"count": 0}))      # {'count': 1}
```

## Test behaviour that needs a checkpointer

`InMemorySaver` keeps a thread in RAM, so a test can pause, inspect and resume without touching disk.
Use a fresh thread id per test.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-approval"}}

paused = app.invoke({"answer": None}, config)
assert sorted(paused) == ["__interrupt__", "answer"]
assert paused["__interrupt__"][0].value == "approve?"

assert app.invoke(lg.Command(resume="yes"), config) == {"answer": "yes"}
```

Three assertions cover the pause, its payload and the resume. The same pattern checks that a
checkpointer recorded as many rows as expected:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-history"}}
app.invoke({"count": 0}, config)
print(len(list(app.get_state_history(config))))     # 3
```

## Test async nodes

An `async def` node is awaited by `ainvoke`; drive it with `asyncio.run` in a synchronous test.

```python
import asyncio
import langgraph_rs as lg

async def bump(state):
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", bump)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

print(asyncio.run(graph.compile().ainvoke({"value": 0})))     # {'value': 1}
```

## Test the failures

Errors are part of the contract, and they are ordinary exceptions: assert the type and the message.

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"n": 0})
except InvalidUpdateError as error:
    print("conflicting writes")      # two writers, no reducer
```

## Keep the graph deterministic in tests

- Replace model calls with a function that returns a fixed message.
- Replace tools with plain functions; `ToolNode` accepts any callable.
- Use a distinct `thread_id` per test so a shared saver cannot leak state between tests.
- Prefer `interrupt()` over timing: it pauses at a known point instead of after a sleep.

## Next steps

- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
