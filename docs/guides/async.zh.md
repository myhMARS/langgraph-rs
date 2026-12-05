# 异步

<p class="subtitle">await 异步节点、并发执行 superstep，并安全地取消。</p>

异步是可选能力，它只改变一件事：节点的等待方式。带 `async def` 节点的图仍然使用同样的通道、同样的
reducer、同样的检查点和同样的流式块；区别在于一个 step 里的任务可以同时等待 I/O，而不是依次等待。
`async` Cargo feature 提供执行器，Python 绑定建立在它之上。

## `async` feature 打开了什么

这个开关属于构建选项，而不是运行时选项。它会引入 Tokio 与 `futures`，并暴露异步构建器、异步编译图、
异步 checkpointer 端口与异步 entrypoint。

| Feature | 增加什么 | 说明 |
|---|---|---|
| `async` | `tokio`、`futures`、`AsyncStateGraph`、`AsyncCompiledGraph`、`AsyncContext`、`AsyncCheckpointer`、`async_task`、`async_entrypoint` | 唯一真正打开异步的开关 |
| `python` | PyO3 扩展模块 | 隐含 `async`，因为绑定为每个编译图都带了一份异步孪生体 |
| `python-async` | 从 `ainvoke` / `astream` 驱动异步图的桥接层 | 隐含 `python` 与 `async` |

由此得到两个推论。用 `--features python` 构建时已经包含异步图，所以只要有绑定，就存在
`AsyncStateGraph`。只启用默认 feature 的构建完全没有执行器，`AsyncStateGraph` 不会被编译进去。

## 一个 super-step 内的多个 await

super-step 仍是推进单位：这一步调度的任务全部被 await、写入合并、检查点落盘，然后边才选择下一步。
在异步图里，等待这件事是并发的 —— 执行器把这一步的 future 放进一个有界窗口轮流推进，因此一个 Rust 节点在等
socket 时不会挡住同批的兄弟节点。

<figure class="dg">
--8<-- "snippets/diagrams/async-superstep-concurrency.zh.svg"
<figcaption><strong>图 1。</strong>异步图的一个 super-step：调度器取出任务，执行器一起推进它们的 future，写入合并，检查点在边路由之前落盘。</figcaption>
</figure>

从左往右读这张图：调度器把这一步的任务交给执行器，执行器轮流推进每个节点 future。某个 future 走到
`.await` 时会让出，执行器转去推进下一个节点，第一个节点继续等待 —— 并发就发生在这里。窗口大小由
`max_concurrency` 限制，因此有一百个 `Send` 任务的一步最多同时跑这么多。等所有 future 都产出写入之后，
合并与检查点的行为与同步图完全一致。

## 异步节点

把节点写成 `async def` 函数即可异步化。两种构建器都接受这种节点，`ainvoke` 负责驱动它。

```python
import asyncio

import langgraph_rs as lg


async def bump(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", bump)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))   # {'value': 1}
```

`StateGraph` 构建的图上，`ainvoke` 会把同步引擎放到工作线程执行并等待该线程，因此事件循环在运行期间
保持空闲。`AsyncStateGraph` 构建的图上，`ainvoke` 等待的是原生执行器。两者的可观察差异见下一节。

## 并行 super-step 的实测

排进同一个 super-step 的两个节点运行在引擎线程池的两个线程上，每个线程驱动自己的事件循环，因此两个
各自 0.2 秒的独立节点大约 0.21 秒结束。

```python
import asyncio
import time

import langgraph_rs as lg


def slow_node(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}

    return node


graph = lg.StateGraph({"items": "append"})
graph.add_node("a", slow_node(1))
graph.add_node("b", slow_node(2))
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

started = time.perf_counter()
print(asyncio.run(graph.compile().ainvoke({"items": []})),
      round(time.perf_counter() - started, 1))       # {'items': [1, 2]} 0.2
```

同一个程序换成 `AsyncStateGraph`，状态相同而耗时不同：执行器在一个 task 上推进这一步的 future，而每个
Python 协程会一直占用该 task 直到返回。

```python
import asyncio
import time

import langgraph_rs as lg


def slow_node(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}

    return node


graph = lg.AsyncStateGraph({"items": "append"})
graph.add_node("a", slow_node(1))
graph.add_node("b", slow_node(2))
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

started = time.perf_counter()
print(asyncio.run(graph.compile().ainvoke({"items": []})),
      round(time.perf_counter() - started, 1))       # {'items': [1, 2]} 0.4
```

| 构建方式 | 两个 0.2 秒节点 | 三个 0.2 秒节点 |
|---|---|---|
| `StateGraph` + `async def` 节点 | 约 0.21 秒 | 约 0.22 秒 |
| `AsyncStateGraph` + `async def` 节点 | 约 0.42 秒 | 约 0.63 秒 |

两行数字在本仓库的构建上可复现。前者之所以重叠，是因为引擎线程池把它们放在不同线程上；后者之所以串行，
是因为一个执行器 task 驱动整个 step。Rust 异步节点没有这个限制：它们的 future 就是普通 Rust future，
socket 上的 `.await` 会让出给执行器，窗口因此能被填满。

## 异步 API 表面

编译图以 `a` 前缀的方法镜像它的同步表面，两族的返回形状一致。

| 调用 | 返回 | 说明 |
|---|---|---|
| `ainvoke(input, config)` | 最终状态 | 走异步执行器；同步构建器上则走工作线程 |
| `abatch(inputs, config)` | 结果列表 | 保持输入顺序，遵守 `max_concurrency` |
| `astream(input, config, stream_mode=…)` | 异步块迭代器 | 默认 `updates`，与同步 `stream` 一致 |
| `astream_events(input, config, version=…)` | 异步事件迭代器 | `v2` 产出异步生成器，`v3` 返回可等待对象 |
| `aget_state(config)` / `aget_state_history(config)` | 快照 / 快照列表 | 历史按最新在前排列 |
| `aupdate_state(config, values)` / `abulk_update_state(…)` | 一个快照 | 在两次运行之间修改线程 |
| `aresume(thread_id, value)` / `aresume_from(…)` | 最终状态 | 继续一个已暂停的线程 |

持久化对两者是同一套：saver 是同一个对象，`AsyncInMemorySaver`、`AsyncPostgresSaver` 与
`AsyncRedisSaver` 是它的原生异步变体。Rust 异步图既接受 `AsyncCheckpointer`，也接受普通的同步
`Checkpointer`；后者由引擎直接调用，若希望这些调用不占用 Tokio worker，可以用 `BlockingSaver` 包装，
把调用移到双线程的阻塞运行时上。

## 异步节点的超时

只有执行过程可以被中止的节点才谈得上超时。Python 协程能在 `await` 处被取消，因此协程节点接受
`timeout`；同步 Python 函数做不到这一点，构建器会在编译阶段直接拒绝这种组合。

```python
import asyncio

import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError


async def slow(state):
    await asyncio.sleep(0.3)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.1)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as error:
    print(error)   # Node 'slow' exceeded its run timeout of 0.100s (elapsed: ...).
```

拒绝是显式的，并且会点名节点：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", lambda state: {"value": state["value"] + 1}, timeout=0.5)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

try:
    graph.compile()
except ValueError as error:
    print(error)   # Node timeouts are only supported for async nodes ...
```

| 节点类型 | 是否接受 `timeout=` | 实际执行什么 |
|---|---|---|
| `async def` | 接受 | 用 `asyncio.wait_for` 取消等待，上报 `NodeTimeoutError` |
| 普通函数 | 不接受 | `compile()` 在运行开始前抛 `ValueError` |
| Rust `AsyncStateGraph` 节点 | 接受，通过 `add_node_with_timeout` / `set_timeout` | `TimeoutPolicy::run_timeout`，失败为 `Error::Timeout` |

Rust 区分两种策略：`run_timeout` 会真正执行，`idle_timeout` 只为 API 兼容而保存，且只由异步执行器构造。
需要上报进度的节点可以调用 `AsyncContext::record_usage` 或 `custom`，空闲看门狗观察的正是这个进度。

## 取消

取消那个 await `ainvoke` 的任务会在调用方抛出 `CancelledError`。图不会假装这次运行没有发生：执行器设置
中止标志，引擎在下一个 super-step 边界响应它，运行就此停止，而不是在无人看管的情况下继续跑完。

```python
import asyncio

import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0.5)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)
app = graph.compile()


async def main():
    task = asyncio.ensure_future(app.ainvoke({"value": 0}))
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        print("cancelled")     # cancelled


asyncio.run(main())
```

如果希望保留已完成的工作并给出原因，在取消之前调用 `RunControl.request_drain(reason)`：运行会在同一个边界以
`Graph drained: <reason>` 结束，这正是[协作式停止](cooperative-stop.md)讨论的内容。

## `AsyncStateGraph` 是本项目自有的构建器

`AsyncStateGraph` 不属于 LangGraph 的 Python API，它是本 crate 的异步构建器，并在两种语言中都有暴露。
它的图跑在 Tokio 上，Rust 节点按值接收状态并额外收到 `AsyncContext`，它的 `add_edge` 只接受单个目标而
不是列表。需要原样移植到 LangGraph 的代码应当使用 `StateGraph` 加 `async def` 节点；全新的 Rust 服务可以
直接使用异步构建器。

## Rust 侧的异步 API

在 Rust 中，异步图是唯一一种节点为 future 的图。节点是"状态加 `AsyncContext` 到 boxed future"的闭包，
因此 `async move` 块与真实 I/O 可以自然组合。

```rust
// From examples/async/native_demo.rs (the `async_native` example).
use langgraph_rs::tokio_runtime::{AsyncContext, AsyncStateGraph};
use langgraph_rs::{
    NodeOutput, State, StateSchema, Usage, record_tokens, record_usage, reducers,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct AgentState {
    question: String,
    answer: String,
    trace: Vec<String>,
}

impl State for AgentState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("question")
            .last_value("answer")
            .with_reducer("trace", reducers::append())
    }
}

fn build() -> langgraph_rs::tokio_runtime::AsyncCompiledGraph<AgentState> {
    AsyncStateGraph::<AgentState>::new()
        .add_node(
            "retrieve",
            |state: AgentState, _context: AsyncContext| async move {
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
        .add_node(
            "judge",
            |_state: AgentState, _context: AsyncContext| async move {
                record_tokens(32, 4)?;
                Ok(NodeOutput::new().set("trace", json!(["judge"])))
            },
        )
        .add_edge(langgraph_rs::START, "retrieve")
        .add_edge("retrieve", "generate")
        .add_edge("generate", "judge")
        .set_finish_point("judge")
        .compile()
        .expect("graph compiles")
}
```

`invoke` 只接收输入并返回状态；`run` 还接收 `RunConfig`，返回的 `RunOutcome` 里 `report` 携带示例打印的
逐节点用量。

```rust
// From examples/async/native_demo.rs: `run` returns the state plus the consumption report.
let outcome = graph
    .run(&input, &RunConfig::new())
    .await
    .expect("graph runs");

eprintln!(
    "usage: {} tokens, ${:.6}, {} ms",
    outcome.report.total_tokens(),
    outcome.report.total_cost_usd(),
    outcome.report.total_duration_millis
);
```

递归预算与同步引擎相同，为 10007 个 super-step，可用 `with_recursion_limit` 或
`LANGGRAPH_DEFAULT_RECURSION_LIMIT` 环境变量覆盖。

## 常见陷阱

| 陷阱 | 会发生什么 | 处理方式 |
|---|---|---|
| 期待 Python 协程节点在异步构建器上重叠 | 这一步的 future 共用一个执行器 task，等待时间相加 | 协程节点用同步构建器，或把节点写成 Rust |
| 给普通 Python 函数传 `timeout=` | `compile()` 抛 `ValueError` | 把节点改成 `async def`，或在调用处限制时间 |
| 以为 `idle_timeout` 会被执行 | 同步引擎只保存它，不做监控 | 使用 `run_timeout`，或在异步节点内部 await |
| 用取消来优雅停止运行 | 调用方看到 `CancelledError`，运行被中止而不是排空 | 取消之前先调用 `RunControl.request_drain` |
| 相信异步 `with_recursion_limit` 的文档注释 | 注释声称预算为 25 | 编译时的默认值是 10007，注释已过期 |
| 为了兼容 LangGraph 而选用 `AsyncStateGraph` | 它不属于 LangGraph 的 API | 保留 `StateGraph` 加 `async def` 节点 |

## 下一步

- [用 Graph API 思考](thinking-in-graph-api.md) — 决定一张图可读性的五个选择
- [工作流与智能体](workflows-and-agents.md) — 六种编排形状，每种都是一个完整程序
- [概览](../examples/index.md) —
