# 并行

<p class="subtitle">superstep、扇出、汇合，以及背后的顺序保证。</p>

Pregel superstep 是并发的单位。step 开始时已就绪的所有任务都会在 step 结束前运行；写入在 step 末尾
按任务顺序合并一次，然后才根据合并后的状态决定下一步。这一条规则同时解释了并发与确定性。

## 同一个 superstep 内的节点

从 `START` 出发的两条静态边会把两个节点放进第一个 superstep：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_node("merge", lambda state: {"out": ["merge"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], "merge")
graph.add_edge("merge", lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b', 'merge']}
```

`add_edge(["a", "b"], "merge")` 不是两条普通边。builder 会创建 `join:a+b:merge` 屏障；两个源节点
各写入自己的名字，只有两个名字都到齐时 `merge` 才会被调度一次。因此即使 sources 分属不同
superstep，target 也只运行一次。

## step 结束后合并写入

任何路由发生前，结果先按任务顺序折叠。多个写入的含义由通道决定：

| 通道 | 并发写入 |
|---|---|
| `last_value` | 非相同值会抛 `ConcurrentUpdate` |
| `any_value` | 最后一个写入生效 |
| `append` / reducer | 按任务顺序从左到右折叠 |
| `topic` | 全部追加 |

所以扇出通常配合 reducer 使用。两个节点同时写同一个 `last_value` 是歧义，不是合并策略；引擎会
报错，而不是静默选一个赢家。

## 用 `Send` 动态扇出

`Send` 为每个 item 创建一个任务，并绕过节点名去重，因此同一个节点可以在一个 superstep 里用不同
输入运行多次：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "dispatch")

print(graph.compile().invoke({"items": []}))   # {'items': [0, 1, 2]}
```

每个 worker 收到的 `Send` 参数就是它的输入状态。如果 worker 完成顺序不应影响结果，请使用可交换的
reducer。

## 观察任务与触发名

`stream_mode="tasks"` 会为每个任务报告开始与结束事件。触发名表示是哪个通道调度的任务：

| 触发名 | 含义 |
|---|---|
| `branch:to:<node>` | 单条静态边或条件边 |
| `join:<sources>:<node>` | 多源 join 屏障打开 |
| `__pregel_push` | `Send` 任务 |

任务开始事件在任务启动时发出；结束事件在 superstep 末尾按任务顺序到达。多个 worker 时开始顺序
可能变化，但合并后的状态保持确定。

## 异步图

`AsyncStateGraph` 使用相同的 superstep 语义：就绪节点会被并发 await，然后写入合并一次。同步节点
会阻塞工作线程，因此 I/O 密集场景应使用 `async def` 节点。

## 失败与取消

- 节点异常按 `RetryPolicy` 重试；永久失败会在写入提交前中止 superstep。
- `interrupt` 会让图带着 pending 任务暂停；成功的兄弟节点保留写入，恢复时不会重跑。
- 协作式停止等待当前 superstep 边界，并保留已提交内容。

## 实践建议

- 分支彼此独立时，可以只扇出、不汇合。
- target 需要所有分支时，用 `add_edge([sources], target)`。
- 分支数量依赖数据时，用 `Send`。
- 合并用 `append`、`add`、自定义 reducer 或 `topic`，不要用 `last_value`。
- 节点函数尽量纯；并行节点的副作用按完成顺序发生，而不是按边声明顺序。

## 相关页面

- [使用 Send 与 Command](graph-api/send-command.md) — `Send`、`Command` 与路由。
- [并行与 Send 示例](../examples/parallelism-and-send.md) — 可运行版本。
- [子图](subgraphs.md) — 嵌套图与命名空间隔离。
- [流式输出](streaming.md) — task、values 与自定义 chunk。

## 下一步

- [状态与记忆](persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](persistence/stores.md) — 带命名空间与搜索的跨线程键值记忆