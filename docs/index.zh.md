# langgraph-rs

<p class="subtitle">用 Rust 实现的 LangGraph 运行时，附 Python 绑定。</p>

**用 Rust 实现的 LangGraph 运行时** —— 同步、状态图驱动的 LLM agent/workflow 编排引擎。

- 节点就是普通函数（Rust 里 `Fn(&State) -> Result<NodeOutput>`，Python 里 `def node(state)`）；
- 引擎负责通道合并、条件边求值、superstep 之间的检查点，以及人工中断与恢复；
- 默认路径没有隐藏的全局状态；异步是可选能力（`AsyncStateGraph` / `async` feature）；
- 附带 Python 绑定：`import langgraph_rs` 替换 `import langgraph`（API 对齐 LangGraph 1.2.25）。

## 一次运行如何推进

一次调用先用输入给通道播种，然后反复执行 super-step，直到没有待执行任务。

<figure class="dg">
--8<-- "snippets/diagrams/run-loop.zh.svg"
<figcaption><strong>图 1。</strong>一次调用先播种通道，然后重复「执行 → 合并 → 路由」这一循环，直到没有任务被调度。</figcaption>
</figure>

从 `route` 回到 `run scheduled nodes` 的每一段箭头就是一个 super-step；递归上限统计的是它，而不是节点执行次数。

## 安装

Rust（`Cargo.toml`）：

```toml
[dependencies]
langgraph-rs = "0.1"
```

Python：扩展必须用 **release** 构建，再组装成可导入的包。

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release      # 产出 target/python/langgraph_rs
$env:PYTHONPATH = "<repo>\target\python"
```

## 最小示例（Python）

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))
```

从 LangGraph 迁移只需改 import 行：`from langgraph...` → `from langgraph_rs...`。

## 能力

- **Graph API** —— 状态声明为带合并规则的通道，节点是普通函数，静态边与条件边，并行 super-step，
  `Send` 扇出与 `Command` 路由。
- **持久化** —— 每个 super-step 都可以落到内存、SQLite、Redis 或 Postgres；线程可查询、可恢复。
- **中断** —— 在节点内部暂停，查看或修改状态，再带着答案继续。
- **记忆** —— 检查点保存线程内状态；store 保存跨线程数据。
- **流式** —— 状态更新、自定义事件、模型 token、任务记录与检查点。
- **时间旅行** —— 从任意检查点重放，或带修改分叉。

## 文档地图

<!-- docs-map:start -->

### Get started

- **[安装](getting-started/installation.md)** — Requirements, the feature flags, and how the Python extension is assembled
- **[快速上手](getting-started/quickstart.md)** — 做一个循环到目标值的计数器图
- **[架构](architecture.md)** — 模块地图、superstep 算法与检查点模型

### Graph API

- **[概览](guides/graph-api/index.md)** — 把工作流建模为状态、节点与边
- **[Graph API 建设清单](guides/graph-api/checklist.md)** — 一张能跑的图需要的决定，做成清单
- **[定义与更新状态](guides/graph-api/state.md)** — 声明通道、reducer、消息与 schema 分层
- **[组合顺序、分支与循环](guides/graph-api/control-flow.md)** — 顺序、分支、循环与递归上限
- **[使用 Send 与 Command](guides/graph-api/send-command.md)** — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
- **[配置节点](guides/graph-api/nodes.md)** — 运行时上下文、重试、超时、错误处理与缓存
- **[可视化你的图](guides/graph-api/visualize.md)** — 把图渲染成 Mermaid、PNG 或 DOT

### Capabilities

- **[记忆](guides/memory.md)** — 线程内的短期记忆 vs store 的长期记忆
- **[时间旅行](guides/time-travel.md)** — 查看线程历史、从检查点重放，或分叉
- **[流式输出](guides/streaming.md)** — 流式输出状态更新、自定义事件、模型 token 与工具调用
- **[事件流](guides/event-streaming.md)** — 用类型化投影替代原始数据块的运行对象
- **[自定义流通道](guides/custom-stream-channels.md)** — 不进入状态、直接送往界面的进度与部分结果
- **[中断](guides/interrupts.md)** — 在节点内部暂停、查看状态、带着答案继续
- **[子图](guides/subgraphs.md)** — 把编译好的图当作节点，拥有自己的命名空间
- **[并行](guides/parallelism.md)** — superstep、扇出、汇合与 `Send`

*Persistence*

- **[概览](guides/persistence/index.md)** — 线程用 checkpoint，跨线程数据用 store
- **[Checkpointers](guides/persistence/checkpointers.md)** — 保存、查看并恢复一个线程的状态
- **[Stores](guides/persistence/stores.md)** — 带命名空间与搜索的跨线程键值记忆

### Reliability

- **[容错](guides/fault-tolerance.md)** — 节点失败时的重试、超时与错误处理
- **[协作式停止](guides/cooperative-stop.md)** — 在 super-step 边界停手，保留已完成的工作

### Deployment

- **[应用结构](guides/application-structure.md)** — 承载一张图的项目该如何组织
- **[测试](guides/testing.md)** — 测试节点、整图、检查点、中断与失败
- **[本地运行一个服务](guides/local-server.md)** — 在没有内置服务器的情况下用 HTTP 暴露编译后的图
- **[部署](guides/deployment.md)** — 构建并分发原生扩展
- **[可观测性](guides/observability.md)** — 流模式、检查点历史与 Rust 侧的逐节点记录
- **[向前兼容](guides/backward-compatibility.md)** — 部署新版本的图而不打断暂停中的线程
- **[前端集成](guides/frontend.md)** — 用户界面订阅的流模式
- **[Studio 与 Agent Chat UI](guides/studio.md)** — 通过 HTTP 层与 Studio 及聊天界面集成

### Patterns

- **[Functional API](guides/functional-api.md)** — 用持久化、中断与流式包装普通函数
- **[异步](guides/async.md)** — 等待异步节点、并发执行 superstep，并安全取消
- **[用 Graph API 思考](guides/thinking-in-graph-api.md)** — 决定一张图可读性的五个选择
- **[工作流与智能体](guides/workflows-and-agents.md)** — 六种编排形状，每种都是一个完整程序

### Examples

- **[概览](examples/index.md)** — Twelve complete programs, grouped by what they teach

*Graph basics*

- **[最小状态图](examples/minimal-state-graph.md)** — 最小的完整图：START、一个节点、END
- **[通道与 reducer](examples/channels-and-reducers.md)** — 写入如何合并：最新值、自定义 reducer、默认值
- **[条件路由](examples/conditional-routing.md)** — 把运行送进循环的路由器
- **[并行与 Send](examples/parallelism-and-send.md)** — 一个 super-step 里跑两个节点，然后按元素扇出任务

*Durable runs*

- **[检查点与时间旅行](examples/checkpoints-and-time-travel.md)** — 重放一个线程，并从更早的步骤分叉
- **[记忆与 store](examples/memory-store.md)** — 活得比线程更久的事实
- **[暂停等待人工输入](examples/interrupts.md)** — 暂停一次运行，再带着答案恢复
- **[流式观察一次运行](examples/streaming.md)** — 同一次运行，用 values、updates、custom 数据块观察
- **[异步节点](examples/async-nodes.md)** — await 节点与并发的 super-step
- **[提前停止运行](examples/cooperative-stop.md)** — 在 super-step 边界停下，保留已完成的工作

*Agents*

- **[构建检索 agent](examples/agentic-rag.md)** — 由模型决定是否检索的 agent 循环
- **[构建查询 agent](examples/sql-agent.md)** — 由模型编写查询、而不是检索文本的 agent 循环

### Reference

- **[案例](case-studies.md)** — 六个可运行程序，以及各自背后的指南
- **[与 LangGraph 对照](comparison/index.md)** — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
- **[兼容性](compatibility.md)** — 迁移路径与仍然存在的行为差异

*Performance*

- **[性能报告](performance-report.md)** — 测量方法、优化项与当前结果
- **[性能审计](performance-audit.md)** — 数字背后的审计，包括被回退的实验

### Project

- **[参与贡献](contributing/index.md)** — 构建、测试、代码布局与一次改动的要求
- **[常见问题](faq.md)** — 常见问题的简短回答
- **[许可](license.md)** — MIT 许可，以及第三方依赖的许可

<!-- docs-map:end -->

## 文档是怎么校验的

- 站点上的每个 Python 片段都由 `python/check_docs_snippets.py` 在 CI 里实际执行；片段一旦失效就会
  让构建失败。本地可运行 `python python/check_docs_snippets.py` 自行检查。
- `python/check_docs_structure.py` 守住站点形状：导航项都能解析、标题与导航标签一致、每页都有中文版与
  副标题、没有孤立页面。
- [与 LangGraph 对照](comparison/index.md)页被查两遍：两半各自独立运行，另外
  `python/check_docs_parity.py` 要求两半的输逐字节一致。
- Rust 快速开始是通过 `pymdownx.snippets` 从 `examples/quickstart/docs_snippet.rs` **原样引入**的，
  而它是一个可编译的示例（`cargo run --example docs_quickstart`），因此不会与代码脱节。
- 其余 Rust 片段都是节选，并在注释里指明它来自哪个可编译示例。

## 校验

仓库自带三层验证：Python 测试套件、与真实 LangGraph 1.2.25 的 parity 场景对照，以及
`examples/` 下每个功能的三种等价实现（LangGraph / Python 绑定 / Rust 原生）与对比脚本。

```powershell
python -m unittest discover -s python\tests
python benchmarks\parity.py
python examples\quickstart\compare.py --check-only
```
