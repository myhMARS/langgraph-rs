# langgraph-rs

<p class="subtitle">用 Rust 实现的 LangGraph 运行时，附 Python 绑定。</p>

**用 Rust 实现的 LangGraph 运行时** —— 同步、状态图驱动的 LLM agent/workflow 编排引擎。

- 节点就是普通函数（Rust 里 `Fn(&State) -> Result<NodeOutput>`，Python 里 `def node(state)`）；
- 引擎负责通道合并、条件边求值、superstep 之间的检查点，以及人工中断与恢复；
- 默认路径没有隐藏的全局状态；异步是可选能力（`AsyncStateGraph` / `async` feature）；
- 附带 Python 绑定：`import langgraph_rs` 替换 `import langgraph`（API 对齐 LangGraph 1.2.25）。

## 一次运行如何推进

一次调用先用输入给通道播种，然后反复执行 super-step，直到没有待执行任务。

```mermaid
flowchart LR
    input["输入状态"] --> seed["通道播种"]
    seed --> step["执行被调度的节点"]
    step --> merge["经 reducer 合并写入"]
    merge --> route{"还有节点吗？"}
    route -- 有 --> step
    route -- 没有 --> output["最终状态"]
```

`merge` 到 `step` 之间每一条箭头就是一个 super-step；递归上限统计的是它，而不是节点执行次数。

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

下表按导航顺序排列：从上往下读即可。

| 页面 | 内容 |
|---|---|
| [概览](index.md) | 是什么、安装、最小示例、能力清单 |
| [安装](getting-started/installation.md) | 环境要求、feature 开关、Python 构建 |
| [快速上手](getting-started/quickstart.md) | 分步写出第一张图（Rust 与 Python） |
| [持久化](guides/persistence/index.md) | 线程用 checkpoint，跨线程数据用 store |
| [Checkpointers](guides/persistence/checkpointers.md) | Saver、线程、`get_state`、持久化强度、与 LangGraph 互通 |
| [Stores](guides/persistence/stores.md) | 带命名空间与搜索的跨线程键值记忆 |
| [容错](guides/fault-tolerance.md) | 重试、超时、错误处理，以及失败后还留下什么 |
| [记忆](guides/memory.md) | 线程内短期记忆 vs store 长期记忆 |
| [流式输出](guides/streaming.md) | 各个流模式与它们的块形状 |
| [事件流](guides/event-streaming.md) | 用类型化投影观察一次运行 |
| [中断](guides/interrupts.md) | 在节点内暂停，带着答案恢复 |
| [时间旅行](guides/time-travel.md) | 历史、重放、分叉 |
| [子图](guides/subgraphs.md) | 把编译好的图当作节点 |
| [工作流与智能体](guides/workflows-and-agents.md) | 六种编排形状，每种都是一个完整程序 |
| [用 Graph API 思考](guides/thinking-in-graph-api.md) | 动手写图之前的五个决定 |
| [建设清单](guides/graph-api/checklist.md) | 同样的决定，做成逐页清单 |
| [Graph API](guides/graph-api/index.md) | 概览 —— 状态、节点、边、super-step |
| [定义与更新状态](guides/graph-api/state.md) | 通道、reducer、消息、schema 分层 |
| [组合顺序、分支与循环](guides/graph-api/control-flow.md) | 静态边与条件边、递归上限 |
| [使用 Send 与 Command](guides/graph-api/send-command.md) | 按任务输入扇出，带更新地跳转 |
| [配置节点](guides/graph-api/nodes.md) | 运行时上下文、重试、超时、缓存 |
| [可视化你的图](guides/graph-api/visualize.md) | Mermaid、PNG 与 DOT 输出 |
| [Functional API](guides/functional-api.md) | `@entrypoint` 与 `@task` |
| [异步](guides/async.md) | `async def` 节点与异步 API |
| [协作式停止](guides/cooperative-stop.md) | 在 super-step 边界停手 |
| [示例](examples/index.md) | 十个完整程序，每个一页 |
| [案例](case-studies.md) | 六个可运行程序，以及各自背后的指南 |
| [与 LangGraph 对照](comparison/index.md) | 同一程序的两侧写法 |
| [架构](architecture.md) | 模块地图、superstep 算法、检查点模型 |
| [应用结构](guides/application-structure.md) | 状态、节点、接线与构建入口 |
| [测试](guides/testing.md) | 节点、整图、检查点、中断与失败路径 |
| [向前兼容](guides/backward-compatibility.md) | 改动图对暂停线程的影响 |
| [本地运行一个服务](guides/local-server.md) | 通过 HTTP 暴露一张图 |
| [前端集成](guides/frontend.md) | 界面订阅的流模式 |
| [自定义流通道](guides/custom-stream-channels.md) | 状态之外送往界面的进度与部分结果 |
| [Studio 与对话界面](guides/studio.md) | 通过 HTTP 接入对话界面与 Studio |
| [部署](guides/deployment.md) | Feature 开关、静态 SQLite、wheel |
| [可观测性](guides/observability.md) | 流模式、检查点历史、Rust trace sink |
| [兼容性](compatibility.md) | 迁移路径与仍然存在的差异 |
| [性能](performance-report.md) | 方法、优化与结果 |
| [性能审计](performance-audit.md) | 数字背后的审计 |
| [常见问题](faq.md) | 反复出现的问题的简短回答 |
| [许可](license.md) | MIT 与第三方许可 |
| [参与贡献](contributing/index.md) | 构建、布局、四道闸门 |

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