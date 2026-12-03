# langgraph-rs

**用 Rust 实现的 LangGraph 运行时** —— 同步、状态图驱动的 LLM agent/workflow 编排引擎。

- 节点是普通函数（Rust 里 `Fn(&State) -> Result<NodeOutput>`，Python 里 `def node(state)`）；
- 引擎负责通道合并、条件路由、superstep 之间的检查点、人工中断与恢复；
- 默认无线程池、无隐藏全局状态；需要异步时用 `AsyncStateGraph`；
- 附带 Python 绑定：`import langgraph_rs` 即可替换 `import langgraph`（API 与 LangGraph 1.2.22 对齐）。

## 安装

Rust（`Cargo.toml`）：

```toml
[dependencies]
langgraph-rs = "0.1"
```

Python：扩展必须用 **release** 构建，然后组装成可导入的包：

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release     # 产出 target/python/langgraph_rs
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
| [示例](examples.md) | 十个可直接运行的片段：状态图、reducer、路由、中断恢复、流式、检查点、`Send`、store、异步、协作式停止 |
| [架构](architecture.md) | 模块地图、superstep 算法、微内核与六边形架构 |
| [架构（中文摘要）](architecture.zh-CN.md) | 上面那篇的中文要点 |
| [与 LangGraph 的兼容性](langgraph-compat.md) | 迁移步骤、逐项对齐情况、**当前已知差异** |
| [逐轮审计记录](compatibility-audit.md) | 每个差异的定位过程与修复证据 |
| [性能报告](performance-report.md) | 测量方法、优化项、结果 |
| [性能审计](performance-audit.md) | 未采用的优化及其原因 |

## 校验

仓库自带三层验证：Python 测试套件、与真实 LangGraph 1.2.22 的 parity 场景对照、以及 `examples/` 下每个功能的三份等价实现（LangGraph / Python 绑定 / Rust 原生）对比。

```powershell
python -m unittest discover -s python\tests
python benchmarks\parity.py
python examples\quickstart\compare.py --check-only
```