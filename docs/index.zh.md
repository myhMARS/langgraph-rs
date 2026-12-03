# langgraph-rs

**用 Rust 实现的 LangGraph 运行时** —— 同步、状态图驱动的 LLM agent/workflow 编排引擎。

- 节点就是普通函数（Rust 里 `Fn(&State) -> Result<NodeOutput>`，Python 里 `def node(state)`）；
- 引擎负责通道合并、条件边求值、superstep 之间的检查点，以及人工中断与恢复；
- 默认路径没有隐藏的全局状态；异步是可选能力（`AsyncStateGraph` / `async` feature）；
- 附带 Python 绑定：`import langgraph_rs` 替换 `import langgraph`（API 对齐 LangGraph 1.2.22）。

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

## 文档

| 页面 | 内容 |
|---|---|
| [快速开始](getting-started/quickstart.md) | 安装，以及 Rust / Python 的第一张图 |
| [与 LangGraph 对照](comparison/index.md) | 十个同一程序的两种写法，并排执行并比对输出 |
| [指南](guides/state-and-channels.md) | 状态与通道、路由、中断、流式、持久化、子图、长期记忆、异步、协作式停止 |
| [示例](examples/index.md) | 十个可直接运行的片段：状态、reducer、路由、中断、流式、检查点、`Send`、store、异步、协作式停止 |
| [架构](architecture.md) | 模块地图、superstep 算法、微内核与六边形架构 |
| [兼容性](compatibility.md) | 迁移步骤、逐项对齐情况、**当前已知差异** |
| [性能报告](performance-report.md) | 测量方法、优化项、结果 |
| [性能审计](performance-audit.md) | 评估过但未采用的优化及原因 |
| [参与贡献](contributing/index.md) | 构建方式、四道闸门、代码布局与一次改动的要求 |
| [常见问题](faq.md) | 常见问题的简短回答 |
| [Rust API 参考](https://myhmars.github.io/langgraph-rs/api/langgraph_rs/index.html) | `cargo doc` 生成的引擎 API |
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

仓库自带三层验证：Python 测试套件、与真实 LangGraph 1.2.22 的 parity 场景对照，以及
`examples/` 下每个功能的三种等价实现（LangGraph / Python 绑定 / Rust 原生）与对比脚本。

```powershell
python -m unittest discover -s python\tests
python benchmarks\parity.py
python examples\quickstart\compare.py --check-only
```