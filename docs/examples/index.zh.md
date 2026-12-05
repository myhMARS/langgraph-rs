# 示例

<p class="subtitle">十二个完整程序，按它们各自教的内容分组。</p>

本节的每一页都是一个程序，而不是一段描述：它先说明问题，再画出图，给出完整源码，打印程序产生的输出，
并解释该输出为什么来自引擎的规则。十二页沿侧边栏的三组展开 —— 图基础、持久运行、智能体 —— 后一组
以前一组为前提。

## 这组示例如何组织

三个分组回答三个不同的问题：一次运行的形状是什么，一次运行如何跨进程边界存活，一个循环如何变成一个
智能体。

<figure class="dg">
--8<-- "snippets/diagrams/ex-learning-path.zh.svg"
<figcaption><strong>图 1。</strong>十二页分为三组：图基础从零开始，持久运行以「已经能跑一次」的图
为前提，智能体以「带工具和停止条件的循环」为前提。</figcaption>
</figure>

左列建立词汇 —— 通道、reducer、路由器、扇出 —— 后续每一页都会复用。中间一列加入保留一次运行的机制：
检查点、store、中断、流、第二个执行器和停止控制。右列把工具放进循环，由模型决定何时调用。

| 分组 | 页数 | 增加什么 | 前提 |
|---|---|---|---|
| 图基础 | 4 | 通道、reducer、条件边、`Send` 扇出 | 只需安装好包 |
| 持久运行 | 6 | 检查点、历史、store、中断、流式、异步、协作式停止 | 一张能跑一次并返回状态的图 |
| 智能体 | 2 | 循环里的 `ToolNode`，以及选择下一步的模型 | 循环、工具与停止条件 |

## 每一页的共同结构

这些页面之所以短，是因为它们彼此可比：每一页按同样的顺序回答同样的六个问题。

| 小节 | 回答什么 |
|---|---|
| 问题 | 这个程序用一句话说做什么 |
| 图 | 哪些节点、按什么顺序运行，节点之间传递什么 |
| 程序 | 完整源码，不省略 import |
| 输出 | 程序实际打印的内容 |
| 为什么能工作 | 哪条引擎规则产生了这个输出 |
| 常见陷阱 | 会破坏这个形状的四到六个错误 |

在示例目录中带有 `native_demo.rs` 的页面，Python 程序之后还会跟着一段 Rust 代码，该代码逐字引自那个
文件。

## 运行一个示例

多数页面都对应 `examples/` 下的一个目录，每个目录里有一份 LangGraph 参考实现、一份 Python 绑定实现，
以及（在存在时）一份原生 Rust 程序。两个智能体页面共用 `examples/tools` 作为 `ToolNode` 的参考，
并各自在它之上构建一个工具。

| 页面 | 目录 | 运行原生版本 |
|---|---|---|
| [最小状态图](minimal-state-graph.md) | `examples/quickstart` | `cargo run --release --example quickstart_native` |
| [通道与 reducer](channels-and-reducers.md) | `examples/state_reducers` | `cargo run --release --example state_reducers_native` |
| [条件路由](conditional-routing.md) | `examples/routing` | `cargo run --release --example routing_native` |
| [并行与 Send](parallelism-and-send.md) | `examples/subgraph` | `cargo run --release --example subgraph_native` |
| [检查点与时间旅行](checkpoints-and-time-travel.md) | `examples/checkpointing` | `cargo run --release --example checkpointing_native` |
| [记忆与 store](memory-store.md) | `examples/store` | `cargo run --release --example store_native` |
| [暂停等待人工输入](interrupts.md) | `examples/interrupt` | `cargo run --release --example interrupt_native` |
| [流式观察一次运行](streaming.md) | `examples/streaming` | `cargo run --release --example streaming_native` |
| [异步节点](async-nodes.md) | `examples/async` | `cargo run --release --example async_native` |
| [构建检索 agent](agentic-rag.md) | `examples/tools` | `cargo run --release --example tools_native` |
| [构建查询 agent](sql-agent.md) | `examples/tools` | `cargo run --release --example tools_native` |

页面上的 Python 片段针对组装好的包运行，文档检查器执行的正是这一路径：

```powershell
python python/build_package.py --release        # 组装 target/python/langgraph_rs
$env:PYTHONPATH = "$PWD\target\python"
python -c "import langgraph_rs; print(langgraph_rs.__doc__.splitlines()[0])"
```

## 常见陷阱

| 陷阱 | 会发生什么 | 处理 |
|---|---|---|
| 把 `python/` 放进 `PYTHONPATH` | 源码树遮蔽组装好的包，import 失败并提示缺编译扩展 | 把 `target/python` 放进路径，并让 `python/` 留在路径外 |
| 用 debug 构建的扩展 | 同一程序慢数倍，报告里的分阶段加速比会塌下来 | 组装包之前先用 `--release` 构建 |
| 配了 checkpointer 却没给线程 | 运行失败，错误信息点名 `thread_id`、`checkpoint_ns` 与 `checkpoint_id` | 每次 invoke 都在 config 里给出 `thread_id` |
| 把映射字面量当作 LangGraph API | `StateGraph({"value": "last_value"})` 是本扩展的语法，LangGraph 要 `TypedDict` 或 `dict` | 需要在两个引擎上都运行时改用 `TypedDict` 写法 |

## 下一步

- [最小状态图](minimal-state-graph.md) — 最小的完整图：START、一个节点、END
- [通道与 reducer](channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
