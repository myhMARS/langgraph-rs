# 兼容性

<p class="subtitle">迁移路径与仍然存在的行为差异。</p>

`langgraph_rs` 的目标版本是 **LangGraph 1.2.25**（当前发布版）；更早的 1.2.x 也在同一套接口覆盖范围内。**不在本页列出的行为，两侧完全一致** —— 同样的结果、
同样的数据结构、同样的调用顺序。

"一致"是测出来的，不是声称的：

| 层次 | 覆盖范围 |
|---|---|
| [逐项对照页](comparison/index.md) | 十个同一程序的两种写法，两半都在 CI 中执行，输出必须逐字节相同 |
| Python 测试套件（约 700 个） | API 面、payload 形状、错误信息 |
| `benchmarks/parity.py`（101 个场景） | 与真实 LangGraph 1.2.25 逐元素比对 |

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
| `runtime.heartbeat()` 计数器 | 每次运行独立 | 进程级共享 | 只影响并行异步节点的超时统计 |
| `entrypoint.stream(stream_mode="values")` | 只产出最终值 | 会先回显输入（`[3, 7]` vs `[7]`） | 取最后一块比对 |
| `entrypoint.stream(stream_mode="updates")` | 先 `{'task': …}` 再 `{'entrypoint': …}` | 只有一个 `None` 块 | 需要结果请用 `invoke`；功能式流不是按任务粒度的 |
| ~~`stream_mode="tools"` payload~~ | 已对齐：`tool-finished` 携带 `ToolMessage`（id 与状态里的消息一致） | 同左 | — |
| `stream_events(Command(resume=...))` | `run.values` / `run.output` 带恢复后的状态 | 两个投影都是空的；`invoke` / `stream` / `get_state` 正确 | 修好之前用 `get_state` 读恢复后的状态 |
| 条件路由器返回 `None` | `ValueError: Branch did not return a valid destination` | 当作"没有目的地"：运行结束 | 显式返回 `END`，不要返回 `None` |
| 从**路由器**返回 `Command` | 警告 `wrote to unknown channel branch:to:Command(...)`，运行继续 | `RuntimeError: invalid route ...` | 改为从节点返回 `Command` |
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
