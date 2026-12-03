# 流式输出

<p class="subtitle">流式输出状态更新、自定义事件、模型 token 与工具调用。</p>

`invoke` 只返回最终状态；`stream` 在运行过程中逐块返回。它也是观察"暂停前发生了什么"的方式。

## 模式一览

| `stream_mode` | 块内容 |
|---|---|
| `"values"` | 每个 superstep 之后的完整状态 |
| `"updates"` | 每个有写入的节点的 `{节点: 写入}` |
| `"custom"` | 节点用 `custom(...)` 发出的事件 |
| `"messages"` | 模型 token，形如 `(chunk, metadata)` |
| `"debug"` | 检查点 / 任务 / 任务结果记录 |
| `"tasks"` | 任务开始与结束 |
| `"checkpoints"` | 每个检查点一块 |
| `"tools"` | 工具调用事件：`tool-started`、`tool-output-delta`、`tool-finished`、`tool-error` |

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

## 同时使用多个模式

传列表时每块都是 `(模式, payload)` 对 —— 即使列表里只有一个元素。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for mode, payload in app.stream({"value": 0}, stream_mode=["values", "updates"]):
    print(mode, payload)
# ('values', {'value': 0})
# ('updates', {'a': {'value': 1}})
```

## 自定义事件

```python
import langgraph_rs as lg

def emit(state):
    lg.custom({"progress": 0.5})
    return {"x": 1}

graph = lg.StateGraph({"x": "last_value"})
graph.add_node("n", emit)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

print(list(graph.compile().stream({"x": 0}, stream_mode="custom")))
# [{'progress': 0.5}]
```

在节点参数之外，也可以直接用 `lg.get_stream_writer()` 取到写入器。

## 子图命名空间

`subgraphs=True` 时每块都是 `(命名空间, payload)`：顶层是空命名空间，嵌套图是 `("sub:<uuid>",)`。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for namespace, payload in app.stream({"value": 0}, stream_mode="updates", subgraphs=True):
    print(namespace, payload)
# ('a',) 0 —— 顶层用空命名空间
# () {'a': {'value': 1}, 'b': {'value': 2}}
```

## 块的时序

块在每个 superstep 结束时送达，而不是整轮跑完才给 —— 慢节点表现为"晚到的块"，而不是长时间的沉默后
突然全部到达。

## 异步

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

async def main():
    async for chunk in app.astream({"value": 0}, stream_mode="updates"):
        print(chunk)

asyncio.run(main())
```

`astream` 接受同样的模式。唯一的例外见[异步](async.md)（`AsyncStateGraph.astream` 是收集式的）。

## v2 事件接口

`app.astream_events(input, version="v2")` 是一个异步迭代器，产出 LangChain 风格的事件
（`on_chain_start`、`on_chain_stream`、`on_chain_end`……），适合消费事件而非状态的调用方。

## 下一步

- [事件流](event-streaming.md) —— 同一次运行的类型化投影。

- [持久化](persistence/index.md) —— 流式背后的检查点机制。
- [示例 §5](../examples/index.md) —— 流式片段。
- [兼容性](../compatibility.md) —— 块顺序的细节。