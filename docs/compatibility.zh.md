# 兼容性

<p class="subtitle">迁移路径，以及按“缺失行为”和“扩展能力”分开的差异。</p>

`langgraph_rs` 的目标版本是 **LangGraph 1.2.25**（当前发布版）；更早的 1.2.x 也在同一套接口覆盖范围内。**不在本页列出的行为，两侧完全一致** —— 同样的结果、
同样的数据结构、同样的调用顺序。

"一致"是测出来的，不是声称的：
| 层次 | 覆盖范围 |
|---|---|
| [逐项对照页](comparison/index.md) | 十个同一程序的两种写法，两半都在 CI 中执行，输出必须逐字节相同 |
| Python 测试套件（857 个） | API 面、payload 形状、错误信息 |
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

## 缺失的 LangGraph 行为

这些是 LangGraph 程序能观察到的“功能尚未完全实现”之处。多数是优雅降级，不是崩溃。

| 场景 | LangGraph 1.2.25 | langgraph_rs | 影响 / 绕过 |
|---|---|---|---|
| 取消正在执行的节点 | 立即取消，在飞结果丢弃 | 节点跑完、结果丢弃，恢复时该节点重跑 | 想优雅停手请用下面的协作式停止 |
| 放弃流（`close()` / `break`） | 立即取消 | 在下一个 superstep 边界停手，已提交的 superstep 保留 | 已提交状态正确；取消延迟一个边界 |
| `InMemoryCache` 的缓存值形状 | `cache.get` 返回节点的写入序列 | `get` / `set` / `aget` / `aset` / `clear` 已实现并驱动引擎，但引擎条目以 `CachedOutput` 字典形式存放在私有命名空间下 | 缓存协议可用于你自己的 key；引擎条目请视为内部实现 |
| `add_node(trace_policy=...)` | 变换节点自身的 LangSmith 追踪负载（`process_inputs` / `process_outputs`） | 接受但忽略：本扩展没有 LangSmith 导出器 | 仅在配置 LangSmith 追踪时有意义 |
| `InMemorySaver(factory=...)` 及内置 saver 的 `factory=` | `defaultdict` 工厂控制内存存储映射及其清理 | `factory=` 抛 `NotImplementedError`；原生 saver 使用 Rust 管理的存储 | 需要自定义存储工厂时用自定义 Python checkpointer |
| `NamedBarrierValueAfterFinish` | 等所有具名写者到齐，且只在图结束时打开 | 已接受；`add_edge([...], target)` 的 deferred join 只运行一次，但通道会在所有写者写完后立即打开，且 `stream_mode="tasks"` 不包含 `join:<sources>:<target>` 触发名 | join 场景请用 deferred 目标；尚未建模精确的“结束时才打开”语义 |
| `checkpoint.serde.event_hooks` | `register_serde_event_listener` 会收到序列化白名单事件 | 模块可以导入，但不发事件 | 只用于 LangGraph 自己的序列化诊断 |

## langgraph_rs 的扩展

这些是 LangGraph 1.2.25 没有的额外能力。LangGraph 程序不需要它们，反向移植时应移除。

| 场景 | langgraph_rs | LangGraph 1.2.25 | 移植说明 |
|---|---|---|---|
| `StateGraph({...})`（映射字面量） | 接受为无类型、宽松的 schema | `TypeError: unhashable type: 'dict'`；应传 TypedDict 类或 `dict` | 仅本扩展支持；移植 LangGraph 代码时去掉 |
| `InMemoryStore(ttl=...)` | 接受默认 TTL 并应用到所有条目 | `InMemoryStore()` 不接受 `ttl`（按 `put` 传入，内存实现不支持） | 仅本扩展支持 |
| `AsyncStateGraph.astream` | 本扩展自有的构建器；`astream` 收集块而非逐 superstep 推送，且异步构建器尚未接入节点级 `input_schema` 与托管值 | —（没有这个类） | 需要逐块送达时用 `StateGraph` + `async def` 节点 |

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
