# 兼容性

<p class="subtitle">迁移路径与仍然存在的行为差异。</p>

`langgraph_rs` 的目标版本是 **LangGraph 1.2.25**（当前发布版）；更早的 1.2.x 也在同一套接口覆盖范围内。**不在本页列出的行为，两侧完全一致** —— 同样的结果、
同样的数据结构、同样的调用顺序。

"一致"是测出来的，不是声称的：

| 层次 | 覆盖范围 |
|---|---|
| [逐项对照页](comparison/index.md) | 十个同一程序的两种写法，两半都在 CI 中执行，输出必须逐字节相同 |
| Python 测试套件（约 700 个） | API 面、payload 形状、错误信息 |
| `benchmarks/parity.py`（102 个场景） | 与真实 LangGraph 1.2.25 逐元素比对 |

## 迁移只需改 import

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.types import Command, interrupt, Send
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.types import Command, interrupt, Send
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

图的定义、节点函数、`compile`、`invoke` / `stream` / `astream`、`get_state`、`update_state`、
`get_state_history` 以及异步 API 都不需要改。

## 怎么读这张差异表

每一行只会落在三种状态之一，只有第三种需要调用方改代码。

```mermaid
flowchart LR
    row["表里的一行"] --> same{"两侧相同吗"}
    same -- 相同 --> aligned["一致<br/>无需改动"]
    same -- 不同 --> differs{"需要绕过吗"}
    differs -- 不需要 --> note["已记录的差异<br/>读说明即可"]
    differs -- 需要 --> action["一行改动<br/>行内已给出"]
```

## 行为差异

| 场景 | LangGraph 1.2.25 | langgraph_rs | 建议 |
|---|---|---|---|
| 取消正在执行的节点 | 立即取消，在飞结果丢弃 | 节点跑完、结果丢弃，恢复时该节点重跑 | 想优雅停手请用下面的协作式停止 |
| 放弃流（`close()` / `break`） | 立即取消 | 在下一个 superstep 边界停手，已提交的 superstep 保留 | — |
| ~~`StateGraph(dict)`（无类型状态）~~ | 已对齐：单通道 `__root__`，节点返回值整体替换状态，同一步两个写者两侧都会抛 `InvalidUpdateError` | 同左 | — |
| `Interrupt` 对象 | `dataclass` | 普通对象，比较/hash/`repr` 一致 | 只有 `dataclasses.is_dataclass()` 不同 |
| `runtime.store` 身份 | 就是传给 `compile()` 的实例 | 一个实现 `BaseStore` 的桥接对象 | 按协议用（`get`/`put`/`search`/`batch`），不要用 `is` |
| `stream_mode=["debug", "tasks"]` 的顺序 | 每个 superstep 内交错（`debug, debug, tasks, debug, tasks, …`） | 一个 superstep 的 `debug` 块全部先于其 `tasks` 块 | 按内容比对，不要按位置 |
| `Send(target, arg)` | 任意 JSON 值 | 必须是 JSON 对象 | 标量请包一层：`Send("w", {"i": i})` |
| `with SqliteSaver.from_conn_string(path)` | 退出时关闭连接；再次使用抛 `sqlite3.ProgrammingError` | 同样在退出时关闭（`close()`、WAL 已落盘、句柄释放）；再次使用抛 `RuntimeError` 并指明数据库已关闭 | 复用已关闭的 saver 时捕获 `RuntimeError` 而非 `sqlite3.ProgrammingError` |
| `app.nodes` / `app.channels` | 名字到节点/通道对象的映射 | 同样是名字映射，但值为 `None` | 用 `in` / `list()` 做内省；对象本身不暴露 |
| `ToolNode(store=...)` | 给 `InjectedStore` 工具提供节点级 store | 只接受 `None`；显式传入会抛 `NotImplementedError` | 把 `store=` 传给 `compile()`，由运行上下文注入 |
| `InMemorySaver(serde=...)` / `factory=...` | 自定义序列化器决定检查点字节 | 只接受 `None`；传自定义对象会抛 `NotImplementedError` | 检查点按与 LangGraph 兼容的 msgpack 编码写出，换别的序列化器会让另一侧读不懂 |
| `inspect.signature(app.invoke)` | 列出 LangGraph 接受的全部关键字 | `(input, config=None, *, durability=None, **kwargs)`：同名关键字在运行时都接受，但签名里不逐个列出 | 以调用能否成功为准，不要依赖签名 |
| `runtime.heartbeat()` 计数器 | 每次运行独立 | 进程级共享 | 只影响并行异步节点的超时统计 |
| `entrypoint.stream(stream_mode="values")` | 只产出最终值 | 会先回显输入（`[3, 7]` vs `[7]`） | 取最后一块比对 |
| `entrypoint.stream(stream_mode="updates")` | 先 `{'task': …}` 再 `{'entrypoint': …}` | 只有一个 `None` 块 | 需要结果请用 `invoke`；功能式流不是按任务粒度的 |
| ~~`stream_mode="tools"` payload~~ | 已对齐：`tool-finished` 携带 `ToolMessage`（id 与状态里的消息一致） | 同左 | — |
| `astream_events(..., version="v3", live=False)` | 与实时路径相同的 `values` | 缺少第一个 `values` 块 | 保持默认的 `live=True` |
| `AsyncStateGraph.astream` | —（没有这个类） | 本扩展自有的构建器；`astream` 收集块而非逐 superstep 推送 | 需要逐块送达时用 `StateGraph` + `async def` 节点 |

已对齐、因此不再列出的：`created_at` 格式、`Interrupt` 相等性、暂停payload形状、
`get_delta_channel_history`（两侧都没有这个 API）、静态断点、`Command` 路由、子图命名空间与恢复、`stream_mode="tools"`（两侧都会发
`tool-started` / `tool-finished`），以及未写入 reducer 通道的默认值（两侧都会物化 `[]`、`0`、`""`、`{}`）。

## 协作式停止

节点跑在工作线程上，无法中途打断，因此停止是协作式的：在下一个 superstep 边界停手，已提交的内容保留。

```python
import threading
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()
graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "compat"}}
outcome = {}

def run():
    try:
        app.invoke({"value": 0}, config, control=control)
        outcome["result"] = "completed"
    except GraphDrained as exc:
        outcome["result"] = f"drained: {exc.reason}"

thread = threading.Thread(target=run)
thread.start()
control.request_drain("用户点了停止")      # 在下一个边界抛 GraphDrained
thread.join()
print(outcome["result"])
```

节点内也可以调用 `get_runtime().control.request_drain("原因")`。完整说明见
[协作式停止](guides/cooperative-stop.md)。

## 历史细节

逐轮的调查记录（每个差异怎么发现、怎么实测、怎么修）在仓库的 `docs/compatibility-audit.md`，
它不进站点 —— 那是历史，不是当前行为。

## 下一步

- [性能报告](performance-report.md) — 测量方法、优化项与当前结果
- [性能审计](performance-audit.md) — 数字背后的审计，包括被回退的实验
- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
