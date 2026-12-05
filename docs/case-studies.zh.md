# 案例

<p class="subtitle">六个可运行程序，以及各自背后的指南。</p>

仓库在 `examples/` 下提供十三个可运行程序，每个都只考察一个机制：状态图、reducer、路由、中断、流式、
检查点、扇出、工具、异步链条、store、工程结构、用量报告与活性检查。本页把这些程序与解释它们的指南一一对应，
再展开团队最常起步的六种形状。程序是"这个能力存在"到"这个能力在这里跑起来"之间最短的路，指南则是"它跑起来
了"到"这个设计是对的"之间最短的路。

## 示例套件

每个功能目录都放着同一个程序的三种等价实现 —— LangGraph 参考实现、Python binding 版本、Rust 原生版本 ——
外加一个断言三者一致的对比脚本。这个结构正是该目录可以作为文档使用的原因：同一张图在 Python 里出现两次、
在 Rust 里出现一次，因此两个引擎之间的差异会表现为对比失败，而不是生产环境里一次悄悄的行为变化。

<figure class="dg">
--8<-- "snippets/diagrams/cases-example-map.zh.svg"
<figcaption><strong>图 1。</strong>按解释它们的指南分组的示例目录：先建图，再让它持久、可观察、可组合，最后是面向交付的程序。</figcaption>
</figure>

从左往右读这张图：左侧每张卡片是一个示例目录，右侧每张卡片是解释该目录所演示机制的指南。这个分组也就是新
贡献者的阅读顺序 —— 先建一张图，再让它持久，然后观察与组合它，最后交付它。

## 这些程序

下表中的每个入口都在当前工作树上执行过，所有构建目标都能通过
`cargo check --examples --features async`。

| 程序 | 入口 | 教什么 | 指南 |
|---|---|---|---|
| `examples/quickstart/` | `cargo run --example quickstart_native` | 一个带类型通道、一个节点，以及一个根据状态值停止的条件循环 | [最小状态图](examples/minimal-state-graph.md) |
| `examples/state_reducers/` | `cargo run --example state_reducers_native` | 两个节点在同一 super-step 写同一批通道，以及每种 reducer 如何处理 | [通道与 reducer](examples/channels-and-reducers.md) |
| `examples/routing/` | `cargo run --example routing_native` | 同一张图里的条件边与 `Command` 跳转 | [条件路由](examples/conditional-routing.md) |
| `examples/interrupt/` | `cargo run --example interrupt_native` | 节点内的 `interrupt()`、暂停快照，以及带答案的 `resume` | [暂停等待人工输入](examples/interrupts.md) |
| `examples/streaming/` | `cargo run --example streaming_native` | 同一次运行通过多种 stream mode 被观察 | [流式一次运行](examples/streaming.md) |
| `examples/checkpointing/` | `cargo run --example checkpointing_native` | 跨多次运行的线程、它的历史，以及一次 `update_state` 分叉 | [检查点与时间旅行](examples/checkpoints-and-time-travel.md) |
| `examples/subgraph/` | `cargo run --example subgraph_native` | 按条目的 `Send` 扇出、reducer 汇合，以及把编译好的子图当作节点 | [并行与 Send](examples/parallelism-and-send.md) |
| `examples/tools/` | `cargo run --example tools_native` | 带两个工具的 `ToolNode`，其中一个读取注入的状态 | [构建检索 agent](examples/agentic-rag.md) |
| `examples/async/` | `cargo run --example async_native --features async` | 异步节点链条与逐节点用量报告 | [异步节点](examples/async-nodes.md) |
| `examples/store/` | `cargo run --example store_native` | 带命名空间的 store、它的搜索，以及什么能活过线程 | [记忆与 store](examples/memory-store.md) |
| `examples/app_structure/` | `cargo run --example docs_app_structure` | 图、它的 schema 与运行时接线在一个 crate 里的位置 | [工程结构](guides/application-structure.md) |
| `examples/observability/` | `cargo run --example docs_observability` | 一次运行结束后返回的执行报告 | [可观测性](guides/observability.md) |
| `examples/streaming-liveness/` | `python examples/streaming-liveness/compare.py --check` | 实时块在产出它的节点结束之前就到达 | [事件流](guides/event-streaming.md) |

其中三个目录被指南逐字包含，因此不会与代码脱节：`quickstart/docs_snippet.rs` 由
[快速上手](getting-started/quickstart.md)包含，`app_structure/docs_snippet.rs` 由[工程结构](guides/application-structure.md)
包含，`observability/docs_snippet.rs` 由[可观测性](guides/observability.md)包含。

## 运行其中一个

原生程序只需要 crate 本身。Python 程序需要把组装好的包放进 `PYTHONPATH`，LangGraph 参考实现还需要安装
`langgraph`；对比脚本在依赖缺失时会明确报错，而不是编造一个结果。

```bash
cargo run --release --example routing_native
python python/build_package.py --release
python examples/routing/binding_demo.py
python examples/routing/compare.py --iterations 200
```

## 案例 1：副作用之前先审批

客服 agent 起草回复，人工审批通过后，图才真正执行该动作。

- 图：在真正执行副作用的节点内部调用 `interrupt()`，并配置 checkpointer 让暂停状态得以保留。
- 程序：`examples/interrupt/`，暂停快照用 `get_state` 读取，`resume` 提供答案。
- 指南：[中断](guides/interrupts.md)、[暂停等待人工输入](examples/interrupts.md)。
- 为什么适用：暂停发生在动作所属的节点内部，所以动作不可能在答案到达之前执行。

## 案例 2：由模型决定是否检索

模型自己判断问题是否需要检索，而不是每一轮都先检索。

- 图：带检索工具的 agent 循环。
- 程序：`examples/tools/` 展示了同样的 `ToolNode` 接线，一个注入状态的工具与一个普通工具并列。
- 指南：[构建检索 agent](examples/agentic-rag.md)、[工作流与智能体](guides/workflows-and-agents.md)。
- 为什么适用：模型之后的条件边让检索成为可选，模型作答时循环结束。

## 案例 3：用数据库回答

问题被翻译成查询，工具执行它，模型汇报结果。

- 图：带查询工具的 agent 循环。
- 程序：`examples/tools/` 保留了这个案例所依赖的工具边界：后端归工具所有。
- 指南：[构建查询 agent](examples/sql-agent.md)。
- 为什么适用：驱动藏在工具后面，换数据库时图不用改。

## 案例 4：长文档流水线

文档被切块，每块并行摘要，最后合并。

- 图：按块 `Send` 扇出，用 `append` reducer 合并摘要。
- 程序：`examples/subgraph/` 按条目用 `Send` 扇出，经 reducer 汇合，再运行一张编译好的子图。
- 指南：[并行与 Send](examples/parallelism-and-send.md)、[使用 Send 与 Command](guides/graph-api/send-command.md)。
- 为什么适用：块的数量只在运行时才知道，这正是 `Send` 存在的场景。

## 案例 5：起草、评审、重写

先写草稿，再打分，直到分数过线。

- 图：带质量闸门的循环，递归上限只是兜底而不是出口。
- 程序：[工作流与智能体](guides/workflows-and-agents.md)里的评估者-优化者。
- 指南：[工作流与智能体](guides/workflows-and-agents.md)、[容错](guides/fault-tolerance.md)。
- 为什么适用：退出条件在路由器里并由状态算出，所以循环按设计终止。

## 案例 6：记得住的对话

线程内保留上下文，线程之间保留事实。

- 图：`MessagesState` 加 checkpointer 负责线程，store 负责事实。
- 程序：`examples/store/` 覆盖 store 那一半，`examples/checkpointing/` 覆盖线程那一半。
- 指南：[记忆](guides/memory.md)、[记忆与 store](examples/memory-store.md)。
- 为什么适用：checkpointer 按线程，store 不按线程，两者在 `compile()` 处组合。

## 这些案例的共同点

- 图只编译一次，多次调用。
- 状态是一小组通道，不靠全局变量传数据。
- 每个循环都有可从状态达到的退出条件，每次暂停都用 `interrupt()`。
- 行为都有本仓库里可运行的程序覆盖，因此指南不会与代码脱节。

## 常见陷阱

| 陷阱 | 症状 | 处理方式 |
|---|---|---|
| 复制 Python 片段却没带导入 | 程序在跑到图之前就因为 `lg` 或 `add_messages` 失败 | 整块复制；每个示例页都是自包含的 |
| 没有组装包就跑 demo | binding 抛 `ImportError` | 执行 `python python/build_package.py --release` 并设置 `PYTHONPATH` |
| 以为没有 `langgraph` 也能跑通 `compare.py` | 脚本报告参考实现缺失，而不是给出对比 | 安装参考实现，或只读 binding 与原生结果 |
| 按形状选案例，而不是按失败模式 | 图形状对了，重试策略却缺失 | 读同一案例对应的容错指南 |
| 把 `examples/streaming-liveness/` 当基准测试 | 用时间断言替代了顺序断言 | 保留顺序断言；时间数字属于 `benchmarks/` |

## 下一步

- [与 LangGraph 对照](comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
- [兼容性](compatibility.md) — 迁移路径与仍然存在的行为差异
- [性能报告](performance-report.md) — 测量方法、优化项与当前结果
