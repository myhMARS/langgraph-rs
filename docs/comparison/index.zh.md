# 与 LangGraph 对照

<p class="subtitle">同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍。</p>

下面每一节都是同一个程序写两遍：一遍用 `langgraph`，一遍用 `langgraph_rs`。**唯一**的区别是 import 行。

两半都由 `python/check_docs_parity.py` 在 CI 中实际执行，并要求输出完全一致 —— 因此打印结果
就是两个库真实的返回值。

## 同样的程序，两行 import

下面每一对只在 import 行不同，图的搭法完全一致。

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
    l1 -.->|"改写 import"| r1
    l2 -.->|保持不变| r2
```

## 1. 最小图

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

## 2. 条件路由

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

## 3. reducer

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

## 4. 中断与恢复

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

## 5. 流式输出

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

## 6. 检查点与历史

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

## 7. `Send` 扇出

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

## 9. 异步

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

## 10. 时间旅行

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

## 11. 通道默认值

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

## 12. 无类型 `dict` 状态（root schema）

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

## 这些对照没有覆盖什么



仍然存在差异的行为 —— 取消与提前关闭流、`Send` 的标量参数、函数式 API 的流形状、`AsyncStateGraph`、
仅部分实现的 `InMemoryCache` 协议、`ToolNode(store=...)` 节点级 store、自定义
`InMemorySaver(serde=...)`，以及少量仅本扩展支持的便利功能 —— 都在[兼容性](../compatibility.md)里带实测数据列出。
本页只展示完全一致的部分，并由 CI 证明。

## 下一步

- [兼容性](../compatibility.md) — 迁移路径与仍然存在的行为差异
- [性能报告](../performance-report.md) — 测量方法、优化项与当前结果
- [性能审计](../performance-audit.md) — 数字背后的审计，包括被回退的实验
