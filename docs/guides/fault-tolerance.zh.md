# 容错

<p class="subtitle">节点失败时的重试、超时与错误处理。</p>

节点可能失败、卡住，甚至拖垮进程。三种机制覆盖这些情况：**重试**处理瞬时错误，**超时**处理永不返回的
尝试，**错误处理**为需要兜底的失败准备替代路径。三者都按节点配置，失败的一次运行会保留检查点已经提交的
内容。

## 失败路径

一次节点尝试要么返回写入，要么返回错误。错误之后有三个出口：重试、节点的处理节点，或者运行中止。

<figure class="dg">
--8<-- "snippets/diagrams/fault-failure-path.zh.svg"
<figcaption><strong>图 1。</strong>一次节点尝试，以及失败之后的三个出口：策略允许时重试、交给节点的错误处理，或者中止运行；中断不走这条路径。</figcaption>
</figure>

从左往右读这张图：尝试要么返回写入，要么返回错误，而决定下一步的只有两个事实 —— 重试策略是否匹配错误
消息，以及是否还有剩余尝试次数。次数用尽后，节点的 `error_handler` 在下一个 super-step 执行；没有处理
节点时，运行以 `Error::Node` 中止。`interrupt()` 不属于这条路径：它抛出的错误类型不同，引擎把它变成暂停，
因此任何策略都不会重试它。

## 重试策略

重试策略限定一次节点尝试被重复的次数，以及两次尝试之间的等待时间。它按节点开启，默认策略不重试任何错误。

在 Rust 里，策略是一个由若干字段构成的值：

| 字段 | 含义 |
|---|---|
| `max_attempts` | 总尝试次数，包含第一次 |
| `initial_backoff` | 第二次尝试前的等待 |
| `multiplier` | 每次失败后等待时间的增长倍数 |
| `max_backoff` | 单次等待的上限 |
| `jitter` | 从等待中确定性扣除的比例 |
| `retry_on` | 允许重试的错误消息子串；为空时使用 LangGraph 的默认集合 |
| `condition` | `retry_on` 的可调用形式，由适配器设置，builder 不提供 |

`RetryPolicy::new(3)` 表示尝试三次且不等待。不设置任何子串时，`should_retry` 复现 LangGraph 的
`default_retry_on`：连接类问题重试，普通编程错误不重试。

```rust
// Compiles and runs as a standalone program against this crate; prints 3.
// The graph shape mirrors examples/app_structure/docs_snippet.rs.
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use langgraph_rs::{NodeOutput, RetryPolicy, RunConfig, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Job {
    attempts: i64,
}

impl langgraph_rs::State for Job {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("attempts")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let policy = RetryPolicy::new(3)
        .with_backoff(Duration::from_millis(10))
        .with_multiplier(2.0)
        .with_max_backoff(Duration::from_millis(100))
        .with_retry_on(["temporary"]);

    let seen = Arc::new(AtomicU32::new(0));
    let graph = StateGraph::<Job>::new()
        .add_node_with_retry("flaky", policy, {
            let seen = seen.clone();
            move |_state: &Job| {
                let attempt = seen.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt < 3 {
                    Err(langgraph_rs::Error::other("temporary failure"))
                } else {
                    Ok(NodeOutput::new().set("attempts", attempt as i64))
                }
            }
        })
        .set_entry_point("flaky")
        .add_edge("flaky", langgraph_rs::END)
        .compile()?;

    let output = graph.invoke(&Job::default(), &RunConfig::new())?;
    assert_eq!(output.attempts, 3);
    Ok(())
}
```

闭包前两次以包含 `temporary` 的消息失败，子串命中，第三次尝试返回结果。`add_node_with_retry` 在注册时挂上
策略；`set_retry(node, policy)` 对已经注册的节点做同样的事。

Python 绑定沿用 LangGraph 的字段名与默认值：`initial_interval` 0.5 秒、`backoff_factor` 2.0、
`max_interval` 128 秒、`jitter` 开启。`retry_on` 接收异常类型而不是子串。

```python
import langgraph_rs as lg

calls = {"n": 0}


def flaky(state):
    calls["n"] += 1
    if calls["n"] < 3:
        raise RuntimeError("boom")
    return {"n": calls["n"]}


graph = lg.StateGraph({"n": "last_value"})
graph.add_node(
    "flaky",
    flaky,
    retry_policy=lg.RetryPolicy(
        max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)
    ),
)
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}))      # {'n': 3}
```

省略 `retry_on` 并不会关闭重试，而是选择 LangGraph 的默认集合。下面这段代码展示两者的差别：连接类错误会被
重试，编程错误不会。

```python
import langgraph_rs as lg


def build(exc_type):
    calls = {"n": 0}

    def node(state):
        calls["n"] += 1
        if calls["n"] < 3:
            raise exc_type("boom")
        return {"n": calls["n"]}

    graph = lg.StateGraph({"n": "last_value"})
    graph.add_node("f", node, retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001))
    graph.add_edge(lg.START, "f")
    graph.add_edge("f", lg.END)
    return graph


print(build(ConnectionError).compile().invoke({"n": 0}))   # {'n': 3}
try:
    build(RuntimeError).compile().invoke({"n": 0})
except RuntimeError:
    print("not retried, raised after the first attempt")
```

!!! warning "被重试的节点必须幂等"
    失败那一次已经产生的副作用不会回滚。扣款、发邮件、往日志追加这类操作，会在每次尝试时重复执行。

## 超时

超时限定一次节点尝试。这里涉及两个时钟：`run_timeout` 约束整次尝试，`idle_timeout` 约束距节点上次上报进度
的时间。

<figure class="dg">
--8<-- "snippets/diagrams/fault-timeout-paths.zh.svg"
<figcaption><strong>图 2。</strong>哪个引擎执行哪个时钟：阻塞式 Rust 引擎只执行 <code>run_timeout</code>，异步引擎两个都执行，而 Python 绑定会拒绝同步节点上的超时。</figcaption>
</figure>

| 引擎 | `run_timeout` | `idle_timeout` |
|---|---|---|
| Rust，阻塞式图 | 执行：尝试跑在辅助线程上，超时以 `Error::Timeout` 失败 | 保存但不执行 |
| Rust，异步图 | 由 `tokio::time::timeout` 执行 | 由带进度检测的包装器执行，失败为 `Error::IdleTimeout` |
| Python，`async def` 节点 | 执行，抛 `NodeTimeoutError` | 接受，由异步引擎执行 |
| Python，普通函数 | `compile()` 以 `ValueError` 拒绝 | 同样拒绝 |

阻塞式引擎无法取消 Rust 闭包，因此把尝试放到辅助线程上运行，并在截止时间到达后停止等待。闭包会继续跑到结束，
迟到的结果被丢弃。超时的尝试因此与失败的尝试没有区别：重试策略或处理节点把它当作普通错误来对待。

```python
import asyncio

import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError


async def slow(state):
    await asyncio.sleep(0.2)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as exc:
    print(exc)      # Node 'slow' exceeded its run timeout of 0.050s (elapsed: 0.050s).
```

同步 Python 节点没有取消点，因此绑定会拒绝这条策略，而不是悄悄丢弃工作。错误在 `compile()` 抛出，图还没有
开始运行。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", lambda state: {"value": 1}, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    graph.compile()
except ValueError as exc:
    print(exc)      # Node timeouts are only supported for async nodes ...
```

`timeout=0.05` 是 `TimeoutPolicy(run_timeout=0.05)` 的简写；策略形式同时接受 `idle_timeout`。在 Rust 里，
`add_node_with_timeout` 与 `set_timeout` 负责挂载策略，`Send::with_timeout` 为动态创建的单个任务覆盖它。

## 错误处理

错误处理节点在失败节点的位置上运行，位于下一个 super-step，其写入替换失败节点的写入。

Rust 在 builder 上声明这条边，处理节点通过 `last_error()` 读取失败信息：

```rust
// Compiles and runs as a standalone program against this crate; prints "handled: nope".
// The graph shape mirrors examples/app_structure/docs_snippet.rs.
use langgraph_rs::{last_error, NodeOutput, RunConfig, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Status {
    status: String,
}

impl langgraph_rs::State for Status {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("status")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let graph = StateGraph::<Status>::new()
        .add_node("boom", |_state: &Status| {
            Err(langgraph_rs::Error::other("nope"))
        })
        .add_node("recover", |_state: &Status| {
            let failure = last_error();
            let message = failure.map(|failure| failure.message).unwrap_or_default();
            Ok(NodeOutput::new().set("status", format!("handled: {message}")))
        })
        .set_entry_point("boom")
        .add_error_edge("boom", "recover")
        .add_edge("recover", langgraph_rs::END)
        .compile()?;

    let output = graph.invoke(&Status::default(), &RunConfig::new())?;
    assert_eq!(output.status, "handled: nope");
    Ok(())
}
```

`last_error()` 返回 `NodeFailure { node, message, attempts }`，其 `Display` 形式为
``node `boom` failed after 1 attempt(s): nope``。在处理节点之外调用时返回 `None`。

Python 绑定把处理节点直接挂在节点上。传入可调用对象时，它会被注册成隐藏节点 `__error_handler__<node>`；传入
字符串时，该字符串指向一个已存在的节点。

```python
import langgraph_rs as lg


def boom(state):
    raise RuntimeError("nope")


def recover(state):
    return {"status": "handled"}


graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=recover)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))      # {'status': 'handled'}
```

有两点限制需要说明。Python 绑定不暴露 `last_error()`，因此 Python 处理节点读不到失败消息；`add_error_edge`
只存在于 Rust，在 Rust 里 `error_handler` 是一个节点名。处理节点自己抛错时，运行以该错误结束。

## 失败留下了什么

| 失败发生的位置 | 调用方看到什么 | 线程保留什么 |
|---|---|---|
| 重试后成功 | 最终状态 | 已提交的每个 super-step；`RunReport` 记录尝试次数（Rust） |
| 重试用尽，有处理节点 | 处理节点写入之后的状态 | 处理节点所在的那一步 |
| 重试用尽，无处理节点 | Python 抛节点自身的异常；Rust 为 `Error::Node` | 上一个检查点，失败任务记录在 `tasks` 中 |
| 超时 | Python 抛 `NodeTimeoutError`；Rust 为 `Error::Timeout` | 上一个检查点 |
| `interrupt()` | 中断载荷，Python 的 `invoke` 不抛异常 | 暂停的那个检查点 |

配了 checkpointer 时，失败被记录在 super-step 开始时生效的那个检查点上：异常处理完之后，`get_state` 仍能
给出该任务的节点名与错误。这让失败的运行不必依赖日志就能排查。

## 持久化强度与崩溃

`durability` 决定一次运行在进程崩溃时能保住多少。默认值是 `async`，把每个检查点排入后台写入线程，并在运行
结束时冲刷；`sync` 在运行继续之前写好每个 super-step；`exit` 只持久化初始、中断和最终三类检查点。在 Python
中该设置随运行配置传入，写成 `{"durability": "sync"}`。

后台写入线程只为可能阻塞的 saver 启动。内存 saver 不会阻塞，因此使用 `InMemorySaver` 时 `async` 与 `sync`
行为一致，崩溃同样会丢掉线程。需要线程可持久，就把 `sqlite`、`redis` 或 `postgres` 与 `durability="sync"`
搭配使用。

## 如何选择

| 现象 | 机制 | 选择条件 |
|---|---|---|
| 网络调用间歇性失败 | 带匹配条件的重试策略 | 该操作可以安全重复 |
| 模型调用偶尔返回限流错误 | 带指数退避的重试策略 | 供应方给出了重试窗口 |
| 节点永久阻塞 | `run_timeout` | 引擎可以停止等待这次尝试 |
| 流式节点在中途停滞 | `idle_timeout` | 图是异步的，或用 Rust 构建 |
| 失败需要一条兜底答案 | 错误处理节点 | 运行应当带着替代写入继续 |
| 失败必须传回调用方 | 不配处理节点 | 这次运行无法产出可用结果 |
| 需要在已知点停手 | `interrupt()` | 由人或服务决定后续 |

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 对带副作用的节点开启重试 | 每次尝试都执行一次副作用 | 把副作用移出节点，或使其幂等 |
| `retry_on` 永不匹配 | 第一次失败就中止运行 | 匹配消息子串（Rust）或异常类型（Python） |
| 在阻塞式 Rust 图上配置 `idle_timeout` | 期限被保存但从不执行 | 改用 `run_timeout`，或改用异步图 |
| 在同步 Python 节点上配置超时 | `compile()` 抛 `ValueError` | 把节点写成 `async def` |
| 处理节点自己抛错 | 运行以该错误结束 | 在处理节点内部兜住，或有意让运行中止 |
| 用抛异常的方式暂停 | 运行失败而不是暂停 | 调用 `interrupt()` |

## 下一步

- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
- [应用结构](application-structure.md) — 承载一张图的项目该如何组织
- [测试](testing.md) — 测试节点、整图、检查点、中断与失败
