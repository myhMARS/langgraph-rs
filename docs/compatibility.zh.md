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
| `StateGraph({...})`（映射字面量） | `TypeError: unhashable type: 'dict'`；应传 TypedDict 类或 `dict` | 接受为无类型、宽松的 schema | 仅本扩展支持；移植 LangGraph 代码时去掉 |
| `InMemoryStore(ttl=...)` | `InMemoryStore()` 不接受 `ttl`（按 `put` 传入，内存实现不支持） | 接受默认 TTL 并应用到所有条目 | 仅本扩展支持 |
| `InMemoryCache` 的缓存值形状 | `cache.get` 返回节点的写入序列 | `get` / `set` / `aget` / `aset` / `clear` 已实现并驱动引擎，但引擎条目以 `CachedOutput` 字典形式存放在私有命名空间下，而不是 LangGraph 的写入序列 | 缓存协议可用于你自己的 key；引擎条目请视为内部实现 |
| `add_node(trace_policy=...)` | 变换节点自身的 LangSmith 追踪负载（`process_inputs` / `process_outputs`） | 接受但忽略：本扩展没有 LangSmith 导出器 | 仅在配置 LangSmith 追踪时有意义 |
| `InMemorySaver(serde=...)` / `factory=...` | 自定义序列化器决定检查点字节 | 只接受 `None`；传自定义对象会抛 `NotImplementedError` | 检查点按与 LangGraph 兼容的 msgpack 编码写出，换别的序列化器会让另一侧读不懂 |
| `AsyncStateGraph.astream` | —（没有这个类） | 本扩展自有的构建器；`astream` 收集块而非逐 superstep 推送，且异步构建器尚未接入节点级 `input_schema` 与托管值 | 需要逐块送达时用 `StateGraph` + `async def` 节点 |
| `DeltaChannel` 内部检查点存储 | 存增量块，并通过重放祖先写入重建历史 | 归约值与 `counters_since_delta_snapshot` 元数据一致，但每个检查点仍直接存完整值，历史也不通过重放祖先写入重建 | 比对状态值与计数器；内部存储方式不同 |
| `NamedBarrierValueAfterFinish` | 等所有具名写者到齐，且只在图结束时打开 | 已接受；`add_edge([...], target)` 的 deferred join 只运行一次，但通道会在所有写者写完后立即打开，且 `stream_mode="tasks"` 不包含 `join:<sources>:<target>` 触发名 | join 场景请用 deferred 目标；尚未建模精确的“结束时才打开”语义 |
| `checkpoint.serde.event_hooks` | `register_serde_event_listener` 会收到序列化白名单事件 | 模块可以导入，但不发事件 | 只用于 LangGraph 自己的序列化诊断 |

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
