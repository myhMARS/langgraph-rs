# langgraph-rs

<p class="subtitle">用 Rust 实现的 LangGraph 运行时，附 Python 绑定。</p>

**用 Rust 实现的 LangGraph 运行时** —— 同步、状态图驱动的 LLM agent/workflow 编排引擎。

- 节点就是普通函数（Rust 里 `Fn(&State) -> Result<NodeOutput>`，Python 里 `def node(state)`）；
- 引擎负责通道合并、条件边求值、superstep 之间的检查点，以及人工中断与恢复；
- 默认路径没有隐藏的全局状态；异步是可选能力（`AsyncStateGraph` / `async` feature）；
- 附带 Python 绑定：`import langgraph_rs` 替换 `import langgraph`（API 对齐 LangGraph 1.2.25）。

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

| 页面 | 内容 |
|---|---|
| [安装](getting-started/installation.md) | 环境要求、feature、Python 构建 |
| [快速上手](getting-started/quickstart.md) | Rust 与 Python 的第一张图 |
| [Graph API](guides/graph-api/index.md) | 状态与通道、reducer、边、`Command`、`Send` |
| [Functional API](guides/functional-api.md) | `@entrypoint` 与 `@task` |
| [持久化](guides/persistence/index.md) | 线程用 checkpointer，跨线程数据用 store |
| [容错](guides/fault-tolerance.md) | 重试、超时、错误处理、持久化强度 |
| [记忆](guides/memory.md) | 线程内短期记忆 vs store 长期记忆 |
| [记忆](guides/persistence/stores.md) | 用 store 保存跨线程数据 |
| [中断](guides/interrupts.md) | 人工介入的暂停与恢复 |
| [流式输出](guides/streaming.md) | 流模式与块形状 |
| [工作流与智能体](guides/workflows-and-agents.md) | 六种编排形状：链式、路由、并行、编排者、评估者、智能体 |
| [子图](guides/subgraphs.md) | 把编译好的图当作节点 |
| [时间旅行](guides/time-travel.md) | 历史、重放、分叉 |
| [异步](guides/async.md) | `async def` 节点与异步 API |
| [协作式停止](guides/cooperative-stop.md) | 在 super-step 边界停手 |
| [示例](examples/index.md) | 十二个可直接运行的片段 |
| [与 LangGraph 对照](comparison/index.md) | 同一程序的两侧写法 |
| [架构](architecture.md) | 模块地图、superstep 算法、检查点模型 |
| [兼容性](compatibility.md) | 迁移与行为差异 |
| [性能报告](performance-report.md) | 测量方法与结果 |
| [参与贡献](contributing/index.md) | 构建、四道闸门、一次改动的要求 |
| [常见问题](faq.md) | 常见问题的简短回答 |
| [Rust API 参考](https://myhmars.github.io/langgraph-rs/api/langgraph_rs/index.html) | `cargo doc` 生成 |
| [许可](license.md) | MIT |

## 文档是怎么校验的

- 站点上的每个 Python 片段都由 `python/check_docs_snippets.py` 在 CI 里实际执行；片段一旦失效就会
  让构建失败。本地可运行 `python python/check_docs_snippets.py` 自行检查。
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