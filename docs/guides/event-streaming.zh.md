# 事件流

<p class="subtitle">用类型化投影替代原始数据块的运行对象。</p>

`stream` 交付的是原始数据块：每个 stream 模式一块。`stream_events` 交付的是一个**运行对象**，
它的属性是同一次运行上的类型化投影 —— `run.values`、`run.messages`、`run.subgraphs`、
`run.interrupts`、`run.output`。

## 运行对象

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()

with app.stream_events({"n": 0}, version="v3") as run:
    print([state["n"] for state in run.values])   # [0, 1]
    print(run.output)                             # {'n': 1}
    print(run.interrupted)                        # False
```

`stream_events` 返回一个上下文管理器。只有迭代某个投影时图才开始运行，而且每个投影都是**单消费者** ——
对 `run.values` 迭代两次会报错。需要分发给多个读者时用 `run.tee(n)`。

| 投影 | 产出 |
|---|---|
| `run.values` | 每个 super-step 之后的状态 |
| `run.messages` | 模型流式输出的消息片段 |
| `run.subgraphs` | 子运行，按子图路径命名 |
| `run.lifecycle` | 运行生命周期事件（`on_chain_start` / `on_chain_end` 形状） |
| `run.output` | 最终状态 |
| `run.interrupts`、`run.interrupted` | 中断 payload，以及运行是否暂停 |

## 中断也是数据

暂停的运行在这里不是异常：迭代投影之后读 `run.interrupts` 即可。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "events"}}

with app.stream_events({"answer": ""}, config, version="v3") as run:
    print(run.interrupted)                       # True
    print(run.interrupts[0].value)               # approve?
```

> 用 `stream_events(Command(resume=...))` 恢复时，目前 `values` / `output` 投影是空的；在被修好之前，
> 恢复后的状态请用 `invoke`、`stream` 或 `get_state` 读取。运行本身是对的 —— 不完整的是投影。

## 工具调用

注册 `ToolCallTransformer` 可以得到 `tool_calls` 投影 —— 每次工具调用一个句柄，带 `tool_name`、
`input`、`output`、`completed`。

```python
import langgraph_rs as lg
from langgraph_rs.graph.message import add_messages
from langgraph_rs.prebuilt import ToolCallTransformer, ToolNode
from langchain_core.messages import AIMessage

def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("tools", ToolNode([add]))
graph.add_edge(lg.START, "tools")
graph.add_edge("tools", lg.END)

app = graph.compile()
call = AIMessage(content="", tool_calls=[{"name": "add", "args": {"a": 1, "b": 2}, "id": "c1"}])

with app.stream_events({"messages": [call]}, version="v3", transformers=[ToolCallTransformer]) as run:
    handles = list(run.tool_calls)                     # 先把投影读完
    print(handles[0].tool_name, handles[0].output.content)     # add 3
```

## LangChain 风格的事件

`astream_events(version="v2")` 产出经典的 `on_chain_start` / `on_chain_stream` / `on_chain_end`
字典，给已经在消费它们的集成用：

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

async def main():
    names = []
    async for event in app.astream_events({"n": 0}, version="v2"):
        names.append(event["event"])
    return names

print(asyncio.run(main())[:2])      # ['on_chain_start', 'on_chain_start']
```

## 下一步

- [中断](interrupts.md) — 在节点内部暂停、查看状态、带着答案继续
- [时间旅行](time-travel.md) — 查看线程历史、从检查点重放，或分叉
- [子图](subgraphs.md) — 把编译好的图当作节点，拥有自己的命名空间
