# 可观测性

<p class="subtitle">流模式、检查点历史，以及 Rust 侧的逐节点记录。</p>

一次运行可以在三个层面观察：运行过程中发出的数据块、checkpointer 留下的历史、以及 Rust 侧收集的逐节点记录。
用哪一层取决于问题是什么：正在发生什么、曾经发生过什么、代价是多少。

## 三个观测层次

每一层回答不同的问题：现在正在发生什么、过去某个线程发生了什么、这次运行的代价是多少。

```mermaid
flowchart TB
    subgraph live["运行中"]
        debug["stream_mode debug<br/>每个步骤与任务"]
        tasks["stream_mode tasks<br/>每节点耗时"]
    end
    subgraph after["运行后"]
        history["get_state_history<br/>带元数据的检查点"]
    end
    subgraph native["Rust 侧"]
        report["RunReport<br/>耗时与用量"]
        sink["TraceSink<br/>每次执行一条记录"]
    end
    live --> logs["日志与指标"]
    after --> logs
    report --> sink
    sink --> logs
```

## 运行中：流模式

`stream_mode="debug"` 把每个 super-step 与每个任务作为结构化载荷报出来，是 Python API 最接近链路追踪的东西：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="debug"):
    print(sorted(chunk))          # ['payload', 'step', 'timestamp', 'type']
    break
```

`stream_mode="tasks"` 把它收窄到任务开始与结束，这足以在外部给每个节点计时。`values` 与 `updates` 报的是
状态而不是事件（见[流式输出](streaming.md)）。

## 运行后：checkpointer 历史

配了 checkpointer 时，每个 super-step 都是一行：`metadata` 带 `step`、`source`、`parents`，`values` 是
那一刻的状态。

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
print(len(rows))                                 # 3：输入、super-step、结束
print(sorted(rows[0].metadata))                  # ['parents', 'source', 'step']
```

这是持久记录：它活过进程，能回答"这次运行在第 2 步看到的状态是什么"。

## Rust 侧：逐节点记录与 trace sink

原生 API 在返回状态的同时返回报告。`RunReport` 持有每个节点的一条 `NodeExecution`（尝试次数、耗时、
是否命中缓存、可选的 `Usage`），并提供汇总方法：

```rust
let outcome = graph.run(&input, &RunConfig::new())?;
println!("{} tokens, ${:.6}", outcome.report.total_tokens(), outcome.report.total_cost_usd());
for (node, usage) in outcome.report.usage_by_node() {
    println!("{node}: {} tokens", usage.total_tokens());
}
```

消耗由节点自己上报（`NodeOutput::with_usage`），所以调用模型的节点记录的就是模型报出的数字。

持续追踪则实现 `TraceSink` 并挂到内核上：每次节点执行结束都会投递给它。下面的例子由 CI 编译
（`cargo run --example docs_observability`）：

```rust
--8<-- "examples/observability/docs_snippet.rs"
```

sink 可以是普通函数，也可以是实现了 `TraceSink` 的类型；把记录转发到日志、指标或 OpenTelemetry 是适配器
的职责，不是引擎的。

## 没有内置的部分

- 没有 LangSmith 客户端，也没有厂商导出器。`TraceSink` 与 `RunReport` 是扩展点。
- Python API 不暴露 `RunReport`；逐节点消耗在本版本中是 Rust 侧能力。
- `runtime.execution_info` 只在调用方提供时才存在；普通 `invoke` 下它是 `None`。

## 下一步

- [向前兼容](backward-compatibility.md) — 在不打断暂停线程的前提下上线新的图版本
- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
