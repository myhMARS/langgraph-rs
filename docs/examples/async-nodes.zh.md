# 异步节点

<p class="subtitle">await 节点与并发的 super-step。</p>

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

`async` 节点用 `StateGraph` 即可；`AsyncStateGraph` 是本扩展额外的构建器（其 `astream` 为收集式，
见[兼容性页](../compatibility.md)）。

## 这张图

```mermaid
flowchart TB
    start(["START"]) --> gather["gather"]
    gather --> a["异步节点 a"]
    gather --> b["异步节点 b"]
    a --> join["汇合"]
    b --> join
    join --> finish(["END"])
```

## 示例说明

- `async def` 节点会被就地 await；`ainvoke` 返回最终状态。
- `astream` 交出的数据块形状与同步路径相同。
- 并发来自 super-step：互不依赖的异步节点会一起跑。

## 变体

再加一个异步节点、从 `START` 引一条边，两个节点会并发执行。`AsyncStateGraph` 是本扩展额外提供的构建器，
它的 `astream` 是收集式的而不是增量式 —— 见[兼容性](../compatibility.md)。

## 下一步

- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
- [构建检索 agent](agentic-rag.md) — 由模型决定是否检索的 agent 循环
- [构建查询 agent](sql-agent.md) — 由模型编写查询、而不是检索文本的 agent 循环
