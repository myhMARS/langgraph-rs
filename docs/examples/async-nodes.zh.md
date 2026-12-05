# 异步节点

<p class="subtitle">await 节点与并发的 super-step。</p>

异步节点是协程而不是普通函数。图的形状不变 —— 同样的通道、边与合并规则都适用 —— 但执行器变了：同一个
super-step 里的节点会被并发 await，`ainvoke` 与 `astream` 把控制权交回事件循环，而不是占住一个工作线程。

## 问题

两个互不依赖的查询应当同时进行，而调用方本来就是异步的。下面的程序把一个同步节点换成协程，await 这次
运行，并收集与同步路径形状相同的更新数据块。

<figure class="dg">
--8<-- "snippets/diagrams/ex-async-superstep.zh.svg"
<figcaption><strong>图 1。</strong>Python 绑定通过每次调用一次桥接抵达 Tokio 运行时；在 super-step
内部，异步节点被并发 await，写入只合并一次。</figcaption>
</figure>

耗时主要落在桥接上，而且这个耗时有形状：asyncio 与 Tokio 之间每次调用一次唤醒，性能报告里实测热态约
0.165 ms，再加上每个节点自身的工作。Rust 侧两者都不用付，这也是本页的原生数字在整个报告里差距最大
的原因。

## 程序

```python
import asyncio
import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0)
    return {"value": state["value"] + 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)
app = graph.compile()


async def main():
    final = await app.ainvoke({"value": 0})
    chunks = [chunk async for chunk in app.astream({"value": 0}, stream_mode="updates")]
    return final, chunks


print(asyncio.run(main()))
```

```text
({'value': 1}, [{'slow': {'value': 1}}])
```

`add_node` 直接接受协程函数；它被就地 await，所以节点仍然返回写入映射。`ainvoke` 是 `invoke` 的
异步孪生，返回同样的合并状态；`astream` 是异步迭代器，其数据块形状与同步 `stream` 完全一致。

## 一个 super-step 里的两个节点

并发来自 super-step，而不是来自节点：一个异步节点独自运行，两个互不依赖的节点会一起被 await。

```python
import asyncio
import langgraph_rs as lg


async def fetch_a(state):
    await asyncio.sleep(0.01)
    return {"trace": ["a"]}


async def fetch_b(state):
    await asyncio.sleep(0.01)
    return {"trace": ["b"]}


graph = lg.StateGraph({"trace": "append"})
graph.add_node("fetch_a", fetch_a)
graph.add_node("fetch_b", fetch_b)
graph.add_edge(lg.START, "fetch_a")
graph.add_edge(lg.START, "fetch_b")
graph.add_edge("fetch_a", lg.END)
graph.add_edge("fetch_b", lg.END)

print(sorted(asyncio.run(graph.compile().ainvoke({"trace": []}))["trace"]))
```

```text
['a', 'b']
```

两个节点都由来自 `START` 的边调度，因此在第一个 super-step 里一起被 await。它们的写入随后通过
`append` 合并，这也是结果要排序打印的原因：两个并发任务的完成顺序不属于契约。

## AsyncStateGraph 构建器

`AsyncStateGraph` 构建的图，其编译形态由运行时驱动，而不是由调用线程驱动。它接受与 `StateGraph`
相同的声明。

```python
import asyncio
import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0)
    return {"value": state["value"] + 1}


async def main():
    graph = lg.AsyncStateGraph({"value": "last_value"})
    graph.add_node("slow", slow)
    graph.add_edge(lg.START, "slow")
    graph.add_edge("slow", lg.END)
    return await graph.compile().ainvoke({"value": 0})


print(asyncio.run(main()))
```

```text
{'value': 1}
```

这个构建器属于本包，而不是 LangGraph；它的 `astream` 收集整次运行的数据块，而不是按 super-step 逐块
交出。需要逐块送达时，受支持的路径是 `StateGraph` 加 `async def` 节点 —— 见[兼容性](../compatibility.md)。

## 同一张图的 Rust 写法

原生异步图按值接收状态，并多一个上下文参数，返回装箱的 future。

```rust
// examples/async/native_demo.rs —— 异步链在原生 API 上的写法。
use langgraph_rs::tokio_runtime::{AsyncContext, AsyncStateGraph};
use langgraph_rs::{
    NodeOutput, RunConfig, State, StateSchema, Usage, record_tokens, record_usage, reducers,
};

AsyncStateGraph::<AgentState>::new()
    .add_node(
        "retrieve",
        |state: AgentState, _context: AsyncContext| async move {
            // Consumption is reported from inside the node, like a real retriever would.
            record_usage(
                Usage::new()
                    .with_model("text-embedding-3-small")
                    .with_input_tokens(64),
            )?;
            Ok(NodeOutput::new()
                .set("answer", format!("context for `{}`", state.question))
                .set("trace", json!(["retrieve"])))
        },
    )
    .add_node(
        "generate",
        |state: AgentState, _context: AsyncContext| async move {
            record_tokens(512, 96)?;
            Ok(NodeOutput::new()
                .set("answer", format!("answer based on: {}", state.answer))
                .set("trace", json!(["generate"])))
        },
    )
    .add_edge(langgraph_rs::START, "retrieve")
    .add_edge("retrieve", "generate")
    .set_finish_point("generate")
    .compile()
    .expect("graph compiles")
```

异步图上的 `invoke` 不接收 `RunConfig`（`graph.invoke(&input).await`），而 `run` 接收一个并返回带
用量报告的 `RunOutcome`。同一文件把这份报告打到 stderr：总 token、总花费与总耗时，然后是每个节点的
token 数。

## 为什么能工作

1. `add_node` 保存协程函数；当它的任务被调度时，执行器 await 它并读取返回的映射。
2. 一个 super-step 的所有任务都 await 完成后才合并，所以两个独立节点在时间上重叠，却谁也看不到对方的
   写入。
3. 合并后的写入走与同步图相同的通道，因此 reducer 的行为完全一致。
4. 没有剩余任务时 `ainvoke` 完成并返回合并状态；`astream` 在每次 await 结束时按节点交出数据块。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 在异步节点里做阻塞调用 | 该 step 的其他任务全都等它 | await 异步客户端，或把工作移到线程 |
| 调用 `app.ainvoke(...)` 却不 await | 只拿到协程对象，运行从未发生 | await 它，或用 `asyncio.run` 驱动 |
| 指望一个异步节点带来并发 | 单个任务没有可重叠的对象 | 在一个 step 里至少调度两个任务 |
| 以为 `AsyncStateGraph.astream` 是增量的 | 它收集整次运行的数据块 | 用 `StateGraph` 加异步节点 |
| 依赖两个任务的完成顺序 | 这个顺序没有定义 | 通过 reducer 合并，需要顺序时再排序 |

## 下一步

- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
- [构建检索 agent](agentic-rag.md) — 由模型决定是否检索的 agent 循环
- [构建查询 agent](sql-agent.md) — 由模型编写查询、而不是检索文本的 agent 循环
