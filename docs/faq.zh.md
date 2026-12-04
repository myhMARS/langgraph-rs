# 常见问题

<p class="subtitle">常见问题的简短回答。</p>

## 哪个问题该看哪一页

下面的问题各自对应一页。

```mermaid
flowchart LR
    q["一个问题"] --> dropin{"要替换 LangGraph 吗"}
    dropin -- 是 --> compat["兼容性"]
    dropin -- 否 --> stop{"要停下长任务吗"}
    stop -- 是 --> drain["协作式停止"]
    stop -- 否 --> state{"状态存在哪里"}
    state -- "线程之内" --> persistence["Checkpointers"]
    state -- "跨线程" --> store["Stores"]
```

## 它能直接替换 `langgraph` 吗？

import 路径层面可以：`from langgraph_rs.graph import StateGraph`、`from langgraph_rs.types import
Command, interrupt, Send`，检查点相关模块在 `langgraph_rs.checkpoint.*` 下，与 LangGraph 一致。
行为上与 LangGraph 一致，例外见[兼容性](compatibility.md)那一份短清单。包名刻意叫 `langgraph_rs`，
所以两者可以同时安装。

## 用同步还是异步？

默认引擎是同步的：节点跑在作用域线程上，一个 superstep 内的节点并行。`async def` 节点会在调用方的
事件循环上 await，因此异步图也能获得同样的并行度，而默认路径里没有运行时。

## 为什么 `invoke` 返回了我没写过的 key？

聚合类通道从类型的空值开始，这与 LangGraph 一致：未写入的 `Annotated[list, operator.add]` 是 `[]`，
`Annotated[int, operator.add]` 是 `0`。如果希望"没写过就不出现"，请用 last-value 通道
（`{"key": "last_value"}`）。

## 长任务怎么停下来？

节点无法在执行中途打断，因此是协作式停止：`control.request_drain(reason)` 在下一个 superstep 边界
停手，保留已提交的工作，并抛 `GraphDrained`。见[协作式停止](guides/cooperative-stop.md)。若改为取消
`await ainvoke(...)`，则会丢弃在飞的 superstep，与 LangGraph 一致。

## 状态存在哪里？

测试用 `InMemorySaver`；需要持久化时用 `SqliteSaver`/`RedisSaver`/`PostgresSaver`。检查点是 JSON 文档，
任何 JSON 工具都能查看；LangGraph 的 SQLite 表可以用 `LangGraphSqliteReader` 读取，`msgpack` 导出
则产出与 LangGraph 兼容的字节。

## 能用 LangChain 的模型和工具吗？

可以 —— 节点就是普通可调用对象，`langgraph_rs.prebuilt` 也提供了与 LangGraph 对应的 `ToolNode` /
`create_react_agent`。

## Rust 会反向调用 Python 吗？

不会。引擎从不 import `langgraph_rs`，Python 包是原生扩展之上的一层绑定。除注释外，
`grep -rn "langgraph_rs" src/` 必须是干净的。

## 与 LangGraph 的一致性怎么验证？

四层：[逐项对照页](comparison/index.md)（两半都在 CI 中执行、输出必须一致）、`benchmarks/parity.py`
的 102 个场景、约 710 个 Python 测试，以及 `examples/` 下每个功能的三份等价实现。

## 为什么 `["debug", "tasks"]` 的块顺序不同？

这是已记录的差异之一：内容一致，但 LangGraph 在每个 superstep 内交错两种模式，而本引擎会把一个
superstep 的 `debug` 块全部排在它的 `tasks` 块之前。请按内容比对，不要按位置 —— 见[兼容性](compatibility.md)。

## 怎么提交修复？

见[参与贡献](contributing/index.md)。每次改动需要：先失败的测试、干净的
`grep -rn "langgraph_rs" src/`，以及行为有差异时补一行兼容性记录。

## 支持哪些 Python 版本？

绑定支持 3.12+：从 3.12 起 `typing.TypedDict` 可以直接配合 pydantic 使用，而 schema 正是由状态定义生成的，
因此为 3.12 写的程序无需改动。**不为 3.10 与 3.11 提供兼容层。** 扩展按稳定 ABI（`abi3`）构建，每个平台一个
wheel 即可覆盖所有受支持的解释器。Rust 需要 1.85+（edition 2024）。

## 下一步

- [许可](license.md) — MIT 许可，以及第三方依赖的许可
