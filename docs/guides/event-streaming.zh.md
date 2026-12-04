# 事件流

<p class="subtitle">用类型化投影替代原始数据块的运行对象。</p>

`stream` 交付的是原始数据块：每个 stream 模式一块。`stream_events` 交付的是一个**运行对象**，
它的属性是同一次运行上的类型化投影 —— `run.values`、`run.messages`、`run.subgraphs`、
`run.interrupts`、`run.output`。

## 一次运行，多个类型化投影

`stream_events` 返回一个运行对象，它的各个属性是同一条事件流的不同投影：状态、消息、工具调用与生命周期。

```mermaid
flowchart LR
    run["stream_events(input)"] --> mux["mux<br/>每类事件一个通道"]
    mux --> values["run.values<br/>状态快照"]
    mux --> messages["run.messages<br/>模型与工具消息"]
    mux --> tool["run.tool_calls<br/>由 transformer 提供"]
    mux --> life["run.lifecycle<br/>开始与结束"]
    mux --> ints["run.interrupts<br/>把暂停当数据"]
```

消费其中一个投影不会消耗其它投影：每个投影在同一次运行上各有自己的队列。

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

> 恢复走的是收集式路径：`stream_events(Command(resume=...))` 会给出恢复前后的状态，`run.output`
> 是最终状态。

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

- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
- [中断](interrupts.md) — 在节点内部暂停、查看状态、带着答案继续
- [前端集成](frontend.md) — 用户界面订阅的流模式
