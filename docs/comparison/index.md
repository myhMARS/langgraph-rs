# LangGraph comparison

<p class="subtitle">The same programs written against `langgraph` and `langgraph_rs`.</p>

Every section below shows the same program twice: once against `langgraph`, once against
`langgraph_rs`. The **only** difference is the import lines.

Both halves are executed by `python/check_docs_parity.py` in CI, which requires identical output —
so the printed output is what both libraries returned.

## Same program, two imports

Every pair below differs only in the import line; the graph is built the same way.

```mermaid
flowchart LR
    subgraph lg["LangGraph"]
        l1["from langgraph.graph import StateGraph, START, END"]
        l2["graph.compile().invoke(...)"]
    end
    subgraph rs["langgraph-rs"]
        r1["from langgraph_rs.graph import StateGraph, START, END"]
        r2["graph.compile().invoke(...)"]
    end
    l1 -.->|"rewrite the import"| r1
    l2 -.->|unchanged| r2
```

## 1. Minimal graph

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

print(graph.compile().invoke({"value": 0})["value"])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

print(graph.compile().invoke({"value": 0})["value"])
```

## 2. Conditional routing

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    n: int

graph = StateGraph(State)
graph.add_node("a", lambda state: {"n": state.get("n", 0) + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges("a", lambda state: "stop" if state.get("n", 0) >= 2 else "a")
graph.add_edge(START, "a")
graph.add_edge("stop", END)

print(graph.compile().invoke({"n": 0})["n"])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    n: int

graph = StateGraph(State)
graph.add_node("a", lambda state: {"n": state.get("n", 0) + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges("a", lambda state: "stop" if state.get("n", 0) >= 2 else "a")
graph.add_edge(START, "a")
graph.add_edge("stop", END)

print(graph.compile().invoke({"n": 0})["n"])
```

## 3. Reducers

```python title="LangGraph"
import operator
from typing import Annotated, TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(START, "add")
graph.add_edge("add", END)

print(graph.compile().invoke({"items": ["a"]})["items"])
```

```python title="langgraph_rs"
import operator
from typing import Annotated, TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(START, "add")
graph.add_edge("add", END)

print(graph.compile().invoke({"items": ["a"]})["items"])
```

## 4. Interrupt and resume

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.types import Command, interrupt
from langgraph.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    answer: str

graph = StateGraph(State)
graph.add_node("ask", lambda state: {"answer": interrupt("approve?")})
graph.add_edge(START, "ask")
graph.add_edge("ask", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

paused = app.invoke({"answer": ""}, config)
print(paused["__interrupt__"][0].value, app.invoke(Command(resume="yes"), config)["answer"])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.types import Command, interrupt
from langgraph_rs.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    answer: str

graph = StateGraph(State)
graph.add_node("ask", lambda state: {"answer": interrupt("approve?")})
graph.add_edge(START, "ask")
graph.add_edge("ask", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

paused = app.invoke({"answer": ""}, config)
print(paused["__interrupt__"][0].value, app.invoke(Command(resume="yes"), config)["answer"])
```

## 5. Streaming

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", END)

print(list(graph.compile().stream({"value": 0}, stream_mode="updates")))
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", END)

print(list(graph.compile().stream({"value": 0}, stream_mode="updates")))
```

## 6. Checkpoints and history

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "history"}}
app.invoke({"value": 0}, config)

print([row.metadata["step"] for row in app.get_state_history(config)])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "history"}}
app.invoke({"value": 0}, config)

print([row.metadata["step"] for row in app.get_state_history(config)])
```

## 7. `Send` fan-out

```python title="LangGraph"
import operator
from typing import Annotated, TypedDict
from langgraph.graph import StateGraph, START
from langgraph.types import Send

class State(TypedDict, total=False):
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [Send("w", {"i": i}) for i in range(3)])
graph.add_edge(START, "src")

print(graph.compile().invoke({"items": []})["items"])
```

```python title="langgraph_rs"
import operator
from typing import Annotated, TypedDict
from langgraph_rs.graph import StateGraph, START
from langgraph_rs.types import Send

class State(TypedDict, total=False):
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [Send("w", {"i": i}) for i in range(3)])
graph.add_edge(START, "src")

print(graph.compile().invoke({"items": []})["items"])
```

## 8. Store

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.store.memory import InMemoryStore

class State(TypedDict, total=False):
    hit: int

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = StateGraph(State)
graph.add_node("n", use_store)
graph.add_edge(START, "n")
graph.add_edge("n", END)

print(graph.compile(store=InMemoryStore()).invoke({"hit": 0})["hit"])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.store.memory import InMemoryStore

class State(TypedDict, total=False):
    hit: int

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = StateGraph(State)
graph.add_node("n", use_store)
graph.add_edge(START, "n")
graph.add_edge("n", END)

print(graph.compile(store=InMemoryStore()).invoke({"hit": 0})["hit"])
```

## 9. Async

```python title="LangGraph"
import asyncio
from typing import TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state.get("value", 0) + 1}

graph = StateGraph(State)
graph.add_node("slow", slow)
graph.add_edge(START, "slow")
graph.add_edge("slow", END)

print(asyncio.run(graph.compile().ainvoke({"value": 0}))["value"])
```

```python title="langgraph_rs"
import asyncio
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    value: int

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state.get("value", 0) + 1}

graph = StateGraph(State)
graph.add_node("slow", slow)
graph.add_edge(START, "slow")
graph.add_edge("slow", END)

print(asyncio.run(graph.compile().ainvoke({"value": 0}))["value"])
```

## 10. Time travel

```python title="LangGraph"
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "fork"}}
app.invoke({"value": 0}, config)

checkpoint = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {
    "thread_id": "fork",
    "checkpoint_id": checkpoint.config["configurable"]["checkpoint_id"],
}}
print(app.invoke({"value": 10}, fork)["value"])
```

```python title="langgraph_rs"
from typing import TypedDict
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.checkpoint.memory import InMemorySaver

class State(TypedDict, total=False):
    value: int

graph = StateGraph(State)
graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
graph.add_edge(START, "inc")
graph.add_edge("inc", END)

app = graph.compile(checkpointer=InMemorySaver())
config = {"configurable": {"thread_id": "fork"}}
app.invoke({"value": 0}, config)

checkpoint = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {
    "thread_id": "fork",
    "checkpoint_id": checkpoint.config["configurable"]["checkpoint_id"],
}}
print(app.invoke({"value": 10}, fork)["value"])
```

## 11. Channel defaults

```python title="LangGraph"
import operator
from typing import Annotated, TypedDict
from langgraph.graph import StateGraph, START, END

class State(TypedDict, total=False):
    n: Annotated[int, operator.add]
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("write_n", lambda state: {"n": 5})
graph.add_edge(START, "write_n")
graph.add_edge("write_n", END)

print(sorted(graph.compile().invoke({}).items(), key=lambda kv: kv[0]))
```

```python title="langgraph_rs"
import operator
from typing import Annotated, TypedDict
from langgraph_rs.graph import StateGraph, START, END

class State(TypedDict, total=False):
    n: Annotated[int, operator.add]
    items: Annotated[list, operator.add]

graph = StateGraph(State)
graph.add_node("write_n", lambda state: {"n": 5})
graph.add_edge(START, "write_n")
graph.add_edge("write_n", END)

print(sorted(graph.compile().invoke({}).items(), key=lambda kv: kv[0]))
```

## 12. Untyped `dict` state (root schema)

```python title="LangGraph"
from langgraph.graph import StateGraph, START, END

graph = StateGraph(dict)
graph.add_node("bump", lambda state: {"count": state.get("count", 0) + 1})
graph.add_edge(START, "bump")
graph.add_edge("bump", END)

print(sorted(graph.compile().invoke({"count": 1}).items()))
```

```python title="langgraph_rs"
from langgraph_rs.graph import StateGraph, START, END

graph = StateGraph(dict)
graph.add_node("bump", lambda state: {"count": state.get("count", 0) + 1})
graph.add_edge(START, "bump")
graph.add_edge("bump", END)

print(sorted(graph.compile().invoke({"count": 1}).items()))
```

## What the pairs do not cover



Behaviour that still differs — cancellation and early stream close, `Send` with scalar
arguments, the functional API's stream shapes, `AsyncStateGraph`, the partial
`InMemoryCache` protocol, a node-level `ToolNode(store=...)`, custom
`InMemorySaver(serde=...)`, and a few extension-only affordances — is listed with
measurements in [Compatibility](../compatibility.md). This page only shows what is
identical, and CI proves it.

## Next steps

- [Compatibility](../compatibility.md) — The migration path and the behavioural differences that remain
- [Performance report](../performance-report.md) — Measurement method, optimisations and current results
- [Performance audit](../performance-audit.md) — The audit behind the numbers, including reverted experiments
