# 异步

<p class="subtitle">await 异步节点、并发执行 superstep，并安全地取消。</p>

异步是可选能力。同一套 `StateGraph` 接受 `async def` 节点，引擎会在调用方的事件循环上 await 它们，
因此一个 superstep 内的节点是真正并发的。

## 两条通道，同一个引擎

同步构建器在调用方线程上执行节点；异步构建器把每个 super-step 交给运行时，因此并行节点才真正重叠。

```mermaid
flowchart TB
    subgraph sync["StateGraph（同步）"]
        s1["super-step"] --> s2["节点 a"] --> s3["节点 b"]
    end
    subgraph asyn["AsyncStateGraph"]
        a1["super-step"] --> a2["节点 a"] --> a3["汇合"]
        a1 --> b2["节点 b"] --> a3
    end
    sync --> same["相同的合并、<br/>相同的检查点"]
    asyn --> same
```

合并方式、检查点与流式块完全一致，区别只在节点如何被 await。

## 异步节点

```python
import asyncio
import langgraph_rs as lg

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))     # {'value': 1}
```

同一张图里可以混用同步与异步节点；同步节点会跑在工作线程上。

## 并行 superstep

同一步启动的节点会一起被 await —— 两个 0.2 秒的节点总共约 0.21 秒，而不是 0.4 秒。它们必须通过
reducer 写入（同一步里两次写同一个 `last_value` 通道会抛 `InvalidUpdateError`，与 LangGraph 一致）。

```python
import asyncio, time
import langgraph_rs as lg

async def make(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}
    return node

async def main():
    graph = lg.StateGraph({"items": "append"})
    graph.add_node("a", await make(1))
    graph.add_node("b", await make(2))
    graph.add_edge(lg.START, "a")
    graph.add_edge(lg.START, "b")
    graph.add_edge("a", lg.END)
    graph.add_edge("b", lg.END)

    app = graph.compile()
    started = time.perf_counter()
    out = await app.ainvoke({"items": []})
    print(round(time.perf_counter() - started, 2), out)   # ~0.21 {'items': [1, 2]}

asyncio.run(main())
```

## 异步 API

| 调用 | 说明 |
|---|---|
| `ainvoke` / `abatch` | 协程；`abatch` 遵守 `max_concurrency` |
| `astream` | 异步迭代器，逐块返回 |
| `astream_events` | LangChain 风格事件（v2） |
| `aget_state` / `aget_state_history` | 异步快照与历史 |
| `aupdate_state` / `abulk_update_state` | 异步改状态 |
| `abatch_as_completed` | 谁先完成先产出谁 |

异步图用 `AsyncRedisSaver` / `AsyncPostgresSaver`。同步 saver（包括 SQLite）也能用：它会被
`BlockingSaver` 包一层，调用放到阻塞线程上执行。

## 取消

取消正在 await `ainvoke` 的任务会在调用方抛 `CancelledError`；在飞的 superstep 被丢弃，恢复时该节点重跑
—— 这与 LangGraph 一致。需要优雅停手请用[协作式停止](cooperative-stop.md)。

## `AsyncStateGraph`（本扩展自有）

`langgraph_rs.AsyncStateGraph` 是本项目额外提供的构建器，不属于 LangGraph 的 API。它的 `astream` 是
**收集式**（用工作线程驱动运行并缓存块），需要逐 superstep 送达时请用 `StateGraph` + `async def` 节点。

## Rust 侧

启用 `async` feature，使用 `langgraph_rs::tokio_runtime::AsyncStateGraph`；节点是异步闭包，按值接收状态。
`AsyncRedisSaver` / `AsyncPostgresSaver` 实现 `AsyncCheckpointer` 端口。

## 下一步

- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
