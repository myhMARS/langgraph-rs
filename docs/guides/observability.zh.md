# 可观测性

<p class="subtitle">流模式、检查点历史与 Rust 侧的逐节点记录。</p>

一次运行留下三类记录：运行期间发出的数据块、每个 super-step 完成后写入的检查点，以及 Rust 侧收集的逐节点执行
记录。三者回答不同的问题 —— 当前在发生什么、过去的线程发生了什么、这次运行花了多少。

## 一次运行的三类记录

三个出口彼此独立：部署可以只用其中一个而不碰另外两个。

<figure class="dg">
--8<-- "snippets/diagrams/obs-run-sinks.zh.svg"
<figcaption><strong>图 1。</strong>一次运行同时喂给三个出口：执行期间的数据块、用于历史回溯的检查点，以及带用量汇总的逐节点跟踪记录。</figcaption>
</figure>

从左往右读这张图：同一个 super-step 循环产出全部三者。数据块流是瞬时的 —— 没有连上的消费者会错过它。检查点
是可持久的，也是唯一能跨进程存活的记录。跟踪记录是进程内的记账：每次节点执行一条，携带耗时、尝试次数、是否
命中缓存，以及节点上报的用量。

## 运行期间：流模式

数据块是关于进行中运行的消息。八个模式分别是 `values`、`updates`、`custom`、`messages`、`debug`、
`tasks`、`checkpoints` 与 `tools`。

`debug` 最接近跟踪：它按 step 发出检查点条目、任务条目与任务结果，每条都带时间戳。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="debug"):
    print(sorted(chunk))          # ['payload', 'step', 'timestamp', 'type']
    print(chunk["type"])          # checkpoint
    break
```

`tasks` 把同样的信息收窄为任务开始与结束，这正是进度列表需要的：开始携带 `name`、`input` 与 `triggers`，
结束携带 `result`、`error` 与 `interrupts`。`values` 报告状态而不是事件，`updates` 报告每个节点的写入。
可以一次请求多个模式；请求多个时，产出的是 `(mode, chunk)` 对。

## 运行之后：检查点历史

检查点才是可持久的记录。每个 super-step 追加一个，历史按最新在前排列。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "audit"}}
app.invoke({"n": 0}, config)

rows = list(app.get_state_history(config))
print(len(rows))                       # 3：输入，然后每个 super-step 一个
print(sorted(rows[0].metadata))        # ['parents', 'source', 'step']
print(rows[0].values)                  # {'n': 1}
```

`metadata` 携带 `step`、`source` 与 `parents`；`values` 是那一刻的状态。`source` 字段用来区分输入检查点与
循环检查点，读者据此找到线程的起点。`get_state_history(before=..., limit=...)` 可以分页读取很长的线程，
而不必一次全部载入。

## Rust 侧：跟踪出口与 RunReport

原生 API 在返回状态的同时返回报告。`RunReport` 为每次节点执行保存一条 `NodeExecution` —— 耗时、尝试次数、
缓存标记、可选的错误与可选的 `Usage` —— 并提供汇总与按节点聚合的辅助方法。

```rust
// Adapted from examples/observability/docs_snippet.rs: the kernel is passed to
// compile_with, so the sink is installed on the graph and the run reaches it.
use std::sync::Arc;

use langgraph_rs::{
    CompileOptions, Kernel, NodeExecution, NodeOutput, RunConfig, StateGraph, StateSchema,
};

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct Count {
    n: i64,
}

impl langgraph_rs::State for Count {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("n")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let sink = Arc::new(|execution: &NodeExecution| {
        eprintln!(
            "node={} step={} millis={} attempts={}",
            execution.node, execution.step, execution.duration_millis, execution.attempts
        );
    });
    let kernel = Kernel::builder().with_trace_sink(sink).build();

    let graph = StateGraph::<Count>::new()
        .add_node("bump", |state: &Count| {
            Ok(NodeOutput::new().set("n", state.n + 1))
        })
        .set_entry_point("bump")
        .add_edge("bump", langgraph_rs::END)
        .compile_with(CompileOptions::new().with_kernel(kernel))?;

    let outcome = graph.run(&Count::default(), &RunConfig::new())?;
    eprintln!(
        "executions={} tokens={}",
        outcome.report.executions().len(),
        outcome.report.total_tokens()
    );
    Ok(())
}
```

每次节点执行结束，出口收到一条记录。闭包即可满足要求，因为 `TraceSink` 为 `Fn(&NodeExecution)` 提供了实现；
转发到日志、指标注册表或 OpenTelemetry 导出器因此是一个函数，而不是一个 trait 对象。

用量由节点自己上报。调用模型的节点用 `record_usage` 或 `record_tokens` 记录模型报告的数字，
`NodeOutput::with_usage` 也能把同样的信息挂到写入上。随后 `outcome.report.total_tokens()`、
`total_cost_usd()` 与 `usage_by_node()` 完成聚合，引擎完全不需要了解供应方。

## 如何选择

| 问题 | 记录 | 选择条件 |
|---|---|---|
| 当前在跑哪一步 | `stream_mode="tasks"` | 界面或进度日志需要实时状态 |
| 每个节点写了什么 | `stream_mode="updates"` | 调用方需要增量而不是状态 |
| 第 2 步时图看到什么 | 检查点历史 | 调试过去的运行，或从某点重放 |
| 每个节点耗时多少 | `RunReport` | 调优 Rust 部署 |
| 这次运行花了多少 | `RunReport` 的用量 | 计费或成本预算 |
| 持续记录每个完成的节点 | `TraceSink` | Rust 侧的指标、跟踪或审计 |

## 没有内置的部分

- 没有 LangSmith 客户端，也没有厂商导出器。扩展点是 `TraceSink` 与 `RunReport`。
- Python 绑定不暴露 `RunReport`；逐节点用量在本版本中属于 Rust 侧能力。Python 调用方改读数据块与检查点历史。
- 服务端推送事件不是运行时特性：流是推送式的，把它变成线上协议是应用的职责
  （[运行本地服务器](local-server.md)）。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 用 `debug` 读状态 | 数据块携带事件，不是合并后的状态 | 使用 `values` 或检查点 |
| 以为 `get_state_history` 最旧在前 | 最新检查点排在最前 | 反向遍历，或向前分页 |
| 构造了 `TraceSink` 却没挂上 | 收不到任何记录 | 把 kernel 传给 `compile_with` |
| 用 `executions().len()` 数尝试次数 | 重试的节点只有一条记录，不是每次尝试一条 | 读该条记录的 `attempts` 字段 |
| 期望用量会自动出现 | 汇总保持为零 | 在节点里调用 `record_usage` 或 `record_tokens` |
| 生产环境记录每个数据块 | 数据量随 token 数增长 | 写之前按模式过滤 |

## 下一步

- [向前兼容](backward-compatibility.md) — 部署新版本的图而不打断暂停中的线程
- [前端集成](frontend.md) — 用户界面订阅的流模式
- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层与 Studio 及聊天界面集成
