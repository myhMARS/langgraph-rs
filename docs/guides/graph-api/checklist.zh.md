# Graph API 建设清单

<p class="subtitle">一张能跑的图需要的决定，做成清单。</p>

一张能跑的图需要六个决定。本页是[用 Graph API 思考](../thinking-in-graph-api.md)的清单形式：每一项都指出
对应的页面，以及它能避免的错误。

## 检查的先后顺序

六项检查按建图的顺序排：状态、schema 分层、控制流、带数据的路由、节点选项、持久化。

```mermaid
flowchart LR
    c1["状态"] --> c2["输入/输出<br/>schema"]
    c2 --> c3["控制流"]
    c3 --> c4["带数据的<br/>路由"]
    c4 --> c5["节点选项"]
    c5 --> c6["持久化<br/>与可见性"]
    c6 --> done["编译并运行"]
```

## 1. 状态

| 问题 | 决定 | 页面 |
|---|---|---|
| 有哪些通道？ | 两个节点共享的数据各一个 | [定义与更新状态](state.md) |
| 并行写入怎么合并？ | 同一 super-step 被写两次的通道都要有 reducer | [定义与更新状态](state.md) |
| 任何写入之前的值是什么？ | 给默认值，读的人永远不会看到缺失的键 | [定义与更新状态](state.md) |
| 有内部状态吗？ | 私有通道，或 `input`/`output` 分层 | [定义与更新状态](state.md) |

**它避免的错误：** 运行时的 `InvalidUpdateError`，或者读到没人写过的通道时 `KeyError`。

## 2. 输入与输出 schema

| 问题 | 决定 | 页面 |
|---|---|---|
| 调用方需要看到全部状态吗？ | 不需要就声明 `output=` | [定义与更新状态](state.md) |
| 调用方可以传部分状态吗？ | 用带默认值的 `input=` schema | [定义与更新状态](state.md) |

## 3. 控制流

| 问题 | 决定 | 页面 |
|---|---|---|
| 固定顺序？ | `add_edge` | [组合顺序、分支与循环](control-flow.md) |
| 按状态分支？ | `add_conditional_edges` + `path_map` | [组合顺序、分支与循环](control-flow.md) |
| 循环会不会停不下来？ | 显式退出条件，递归上限作兜底 | [组合顺序、分支与循环](control-flow.md) |
| 多个入口？ | 每个入口一条从 `START` 出发的边 | [Graph API 概览](index.md) |

## 4. 带数据的路由

| 问题 | 决定 | 页面 |
|---|---|---|
| 一步里既写状态又跳转？ | `Command(update=..., goto=...)` | [使用 Send 与 Command](send-command.md) |
| 运行时才知道有几个任务？ | `Send("node", payload)` | [使用 Send 与 Command](send-command.md) |
| 复用一段已编译的流程？ | 子图节点 | [子图](../subgraphs.md) |

## 5. 节点选项

| 问题 | 决定 | 页面 |
|---|---|---|
| 调用会不会瞬时失败？ | `retry_policy=`，并显式写 `retry_on` | [配置节点](nodes.md) |
| 会不会卡住？ | **异步**节点上的 `timeout=` | [配置节点](nodes.md) |
| 有没有兜底？ | `error_handler=` | [配置节点](nodes.md) |
| 又贵又是纯函数？ | `cache_policy=` + `compile(cache=...)` | [配置节点](nodes.md) |

## 6. 持久化与可见性

| 问题 | 决定 | 页面 |
|---|---|---|
| 崩溃后要能恢复？ | `compile(checkpointer=...)` + `thread_id` | [Checkpointers](../persistence/checkpointers.md) |
| 跨线程的数据？ | `compile(store=...)` | [Stores](../persistence/stores.md) |
| 需要人工介入？ | `interrupt()` + `Command(resume=...)` | [中断](../interrupts.md) |
| 给 UI 报进度？ | `stream` 或 `stream_events` | [流式输出](../streaming.md)、[事件流](../event-streaming.md) |
| 要一张图给人看？ | `get_graph().draw_mermaid()` | [可视化你的图](visualize.md) |

## 怎么验证

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "last_value", "total": "last_value"})
graph.add_node("sum", lambda state: {"total": sum(state["items"])})
graph.add_edge(lg.START, "sum")
graph.add_edge("sum", lg.END)

app = graph.compile()
print(sorted(app.get_graph().nodes))              # 图里会出现的所有节点
print(app.invoke({"items": [1, 2, 3], "total": 0}))   # {'items': [1, 2, 3], 'total': 6}
```

两个检查能在写测试之前抓住大多数错误：节点列表（每个节点都接上了吗？）和一次小的端到端输入（每个通道都拿到
值了吗？）。

## 下一步

- [定义与更新状态](state.md) — 声明通道、reducer、消息与 schema 分层
- [组合顺序、分支与循环](control-flow.md) — 顺序、分支、循环与递归上限
- [使用 Send 与 Command](send-command.md) — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
