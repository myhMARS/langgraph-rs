# 兼容性

<p class="subtitle">迁移路径，以及按「缺失行为」和「扩展能力」分开的差异。</p>

`langgraph_rs` 的目标版本是 **LangGraph 1.2.25**，1.2.x 各版本都在同一套接口覆盖范围内。为 LangGraph
写的程序通常只改 import 行就能跑；剩下的差异是一小串「缺失或延迟的行为」，以及更短的一串「本包额外的
行为」。

## 迁移如何进行

迁移就是改 import。图的定义、节点函数、`compile`、`invoke`、`stream`、`astream`、`get_state`、
`update_state`、`get_state_history` 以及异步 API 都保留原来的名字与形状。

<figure class="dg">
--8<-- "snippets/diagrams/compat-migration-path.zh.svg"
<figcaption><strong>图 1。</strong>只有 import 行会变：图 API、编译、调用、流式与状态读取都保留原名，
另有两点行为需要在首次运行之后复查。</figcaption>
</figure>

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.types import Command, interrupt, Send
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.types import Command, interrupt, Send
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

模块布局刻意对齐 LangGraph：`graph`、`types`、`checkpoint.memory`、`prebuilt`、`errors` 与 `config`
在新包名下都存在。因此从这些模块 import 的程序不需要别的改动，这正是图底部两行所限定的性质 —— 取消与
追踪是首次运行时可能表现不同的两处。

## 一致性如何度量

「一致」是测出来的，不是声称的，共分四层。

| 层次 | 覆盖范围 |
|---|---|
| [逐项对照页](comparison/index.md) | 十个同一程序的两种写法，两半都在 CI 中执行，输出必须逐字节相同 |
| Python 测试套件（866 个） | API 面、payload 形状、错误信息 |
| `benchmarks/parity.py`（102 个场景） | 与真实 LangGraph 1.2.25 逐元素比对 |
| 文档检查 | 本站每个 Python 片段都能对着组装好的包运行 |

## 缺失的 LangGraph 行为

这些是 LangGraph 程序能观察到的「功能尚未完全实现」之处。多数是优雅降级，而不是崩溃。

<figure class="dg">
--8<-- "snippets/diagrams/compat-differences.zh.svg"
<figcaption><strong>图 2。</strong>差异有两个方向：从 LangGraph 迁移过来时会延迟或缺失的行为，以及
只在这里存在、反向移植时必须去掉的行为。</figcaption>
</figure>

| 场景 | LangGraph 1.2.25 | langgraph_rs | 影响与绕过 |
|---|---|---|---|
| 取消正在执行的节点 | 立即取消，在飞结果丢弃 | 节点跑完、结果丢弃，恢复时该节点重跑 | 想优雅停手请用下面的协作式停止 |
| 放弃流（`close()` 或 `break`） | 立即取消 | 在下一个 super-step 边界停手，已提交的 super-step 保留 | 已提交状态正确；取消延迟一个边界 |
| async generator 节点（`async def node(state): … yield …`） | 作为协程驱动；`ainvoke` 收集 yield 出的写入 | 调用返回的是 async generator 对象，不是节点输出：`InvalidUpdateError: Expected dict, got <async_generator object …>` | 用协程直接返回 dict；需要增量输出时用 `get_stream_writer()` |
| sync generator 节点（`def node(state): … yield …`） | `invoke` 与 `ainvoke` 都能跑 | 同样被拒：`Expected dict, got <generator object …>` | 直接返回 dict，不要 yield |
| `debug`、`tasks`、`checkpoints` 模式下的节点内写入，或单元素 mode 列表，或 `Command` 输入 | 写入即投递 | 节点返回后才收集，因此晚一个节点到达 | 用单个 mode 字符串并避开这三种模式，或改用 `stream_live` / `stream_events` 读取运行 |
| `AsyncCompiledGraph.astream()` 的节点内写入 | 写入即投递 | 未传 `live_sink=` 时按节点缓冲 | 传 `live_sink`，或改用 `stream_events` / `stream_live` |
| 没有 JSON 形态的状态值（任意 Python 对象） | 用 msgpack 序列化进检查点 | 存成 `{"__langgraph_rs_object__": id}`，指向进程内的一张表（最多 4096 项） | 让状态保持可 JSON 序列化；活对象放 `context` 或 store，状态里只放 key |
| `AsyncStateGraph(input_schema=…, output_schema=…, private_schema=…, managed_values=True)` | 应用这些通道视图 | 关键字被接受但**忽略**：异步构建器只接状态 schema | 用 `StateGraph` 构建再 await 结果 —— 它编译出的图本身就有 `ainvoke` 与 `astream` |
| 构造 `langgraph.pregel.Pregel()` 与 `NodeBuilder` | 构造运行时的真实类 | 名字与 `isinstance` 关系都在；构造会抛 `NotImplementedError` | 用 `StateGraph` 建图；编译后的图本身就是 `Pregel` 实例，类型判断可用 |
| 导入 `langgraph._internal.*` | 属于该包 | 不存在 | 两边都是私有；没有受支持的程序会导入它 |
| `InMemoryCache` 的缓存值形状 | `cache.get` 返回节点的写入序列 | `get` / `set` / `aget` / `aset` / `clear` 已实现并驱动引擎，但引擎条目以 `CachedOutput` 字典形式存放在私有命名空间下 | 缓存协议可用于自定义 key；引擎条目请视为内部实现 |
| `add_node(trace_policy=...)` | 变换节点自身的 LangSmith 追踪负载（`process_inputs` / `process_outputs`） | 接受但忽略：本包没有 LangSmith 导出器 | 仅在配置 LangSmith 追踪时有意义 |

## langgraph_rs 的扩展

这些是 LangGraph 1.2.25 没有的额外能力。LangGraph 程序不需要它们，反向移植时应移除。

| 场景 | langgraph_rs | LangGraph 1.2.25 | 移植说明 |
|---|---|---|---|
| `StateGraph({...})`（映射字面量） | 接受为无类型、宽松的 schema | `TypeError: unhashable type: 'dict'`；应传 TypedDict 类或 `dict` | 仅本包支持；需要在两个引擎上都运行时改用 TypedDict |
| `InMemoryStore(ttl=...)` | 接受默认 TTL 并应用到所有条目 | `InMemoryStore()` 不接受 `ttl`（按 `put` 传入，内存实现不支持） | 仅本包支持 |
| `AsyncStateGraph.astream` | 本包自有的构建器；`astream` 收集块而非逐 superstep 推送，且异步构建器尚未接入节点级 `input_schema` 与托管值 | 没有这个类 | 需要逐块送达时用 `StateGraph` 加 `async def` 节点 |

## 协作式停止

节点跑在工作线程上，因此停止是协作式的：引擎在下一个 super-step 边界停手，并保留已经提交的内容。

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()
control.request_drain("user pressed stop")     # 在下一个边界抛 GraphDrained

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "compat"}}
try:
    app.invoke({"value": 0}, config, control=control)
    print("completed")
except GraphDrained as error:
    print("drained:", error.reason)
print(app.get_state(config)["next"])
```

```text
drained: user pressed stop
('__start__',)
```

节点内也可以调用 `get_runtime().control.request_drain("原因")` 请求同样的停止，线程之后用
`invoke(None, config)` 从停下的位置继续。[协作式停止](guides/cooperative-stop.md)给出完整说明，
包括排空与取消的区别。

## 历史细节

逐轮的调查记录 —— 每个差异怎么发现、怎么实测、怎么修 —— 在仓库的 `docs/compatibility-audit.md`，
它不进站点：那是历史，不是当前行为。

## 下一步

- [性能报告](performance-report.md) — 测量方法、优化项与当前结果
- [性能审计](performance-audit.md) — 数字背后的审计，包括被回退的实验
- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
