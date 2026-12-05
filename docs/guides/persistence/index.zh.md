# 持久化

<p class="subtitle">线程用 checkpoint，跨线程数据用 store。</p>

持久化有两层，生命周期不同。**checkpointer** 在 super-step 之间保存一个线程的状态，让一次运行可以
被查看、恢复、回溯；**store** 保存用户画像、学到的事实、缓存结果这类应用数据，供多个线程读取。一张图
可以只配其中一层，也可以两层都配。

这个划分重要的原因是两层回答的问题不同："这次运行停在哪"属于 checkpointer；"系统对这个用户了解什么"
属于 store。

## 两层

checkpointer 按线程保存一条检查点链；store 保存按命名空间组织的键值文档，所有线程共享。

<figure class="dg">
--8<-- "snippets/diagrams/persist-scope.zh.svg"
<figcaption><strong>图 1。</strong>两种作用域：checkpointer 为每个线程保存一条链，store 保存任何线程都能读的带命名空间的值。</figcaption>
</figure>

左栏是私有的：每个 `thread_id` 拥有一条链，一个线程看不到另一个线程的检查点。右栏是共享的：一个键挂在
`("users", "ada")` 这样的命名空间元组下，知道该命名空间的线程都能读写它。

保留策略也按层设置。`prune_thread` 把一条链裁剪到最近 N 个检查点，`delete_thread` 删掉整条链；store 的键
用 `delete` 删除。后端支持 TTL 时，store 里的条目还可以自行过期。

## 线程是一条检查点链

检查点是某个线程在一个 super-step 之后的状态：通道值、仍被调度的任务，以及把它与父检查点关联起来的
元数据。

<figure class="dg">
--8<-- "snippets/diagrams/persist-thread-history.zh.svg"
<figcaption><strong>图 2。</strong>每个 super-step 追加一个检查点：最新的一个说明线程停在哪，父链接说明它是怎么走到这里的。</figcaption>
</figure>

一个两节点的图在中断处暂停时会出现四个检查点。第一个记录输入被播种的状态，中间两个记录每一步合并之后的
状态，虚线那个是暂停状态，它的 `next` 仍列出被中断的节点。`get_state` 返回最新的检查点；`get_state_history`
沿 `parent_id` 遍历整条链，按最新在前的顺序返回每一行。

检查点写在 super-step 之间，从不写在其中。正因为它落在这个边界上，恢复、时间旅行与中断才能共用同一个对象。

## 两层如何配合

一次受监督的运行按下面的顺序触及两层：

1. 输入播种通道；配了 checkpointer 时，播种后的状态作为线程的第一个检查点落盘。
2. 每个 super-step 执行、写入合并，按持久化强度的要求写一个检查点。
3. 需要共享数据的节点访问 store：`put` 写入文档，`get` 与 `search` 读回。
4. 暂停 —— `interrupt()`、静态断点、崩溃 —— 把最新的检查点留作下一次调用的起点。
5. 同一 `thread_id` 上的下一次调用恢复该检查点并继续；新的 `thread_id` 在同一个 store 之上开一条空链。

| 层 | 单位 | 何时写入 | 谁来读 |
|---|---|---|---|
| Checkpointer | 一个线程，每个检查点一行 | super-step 之间 | `get_state`、`get_state_history`、恢复 |
| Store | 一个命名空间加键 | 节点调用 `put` 时 | 任何线程、任何运行、`search` |

store 还可以按运行挂载：`RunConfig::with_store` 覆盖单次运行使用的 store，`StateGraph::with_store`
在构建图时设置它。checkpointer 没有按运行覆盖的入口 —— 一张编译好的图要么有、要么没有，具体写进哪条链由
线程 id 决定。

## 编译时配置一层或两层

`compile()` 以关键字参数接收两层，任意一层都可以省略。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),   # 线程内状态
    store=lg.InMemoryStore(),          # 跨线程数据
)
print(app.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))   # {'value': 1}
```

挂上 checkpointer 之后 `thread_id` 就不再可选。缺少它时运行直接失败，报
`ValueError: Checkpointer requires one or more of the following 'configurable' keys: thread_id,
checkpoint_ns, checkpoint_id`，而不是悄悄不持久化。

没有 checkpointer 的图是无状态的：`interrupt()` 仍然交出载荷，但暂停没有可依附的线程，
`Command(resume=...)` 会拒绝启动：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # 不配 checkpointer
print(app.invoke({"answer": None}))                    # {'answer': None, '__interrupt__': [...]}

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

### 持久化强度

`durability` 决定一次运行写检查点的频率：

| 取值 | 写入 | 什么时候选 |
|---|---|---|
| `"sync"` | 每个 super-step 之后 | 崩溃最多丢失正在执行的那一步 |
| `"async"` | 排入后台写入线程；运行结束或暂停时冲刷队列 | 在意写入延迟，且可以接受崩溃丢失最新若干步 |
| `"exit"` | 只写输入、中断、最终三种检查点 | 线程是运行日志，不是可恢复的游标 |

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

print(app.invoke({"value": 0}, {"configurable": {"thread_id": "d"}}, durability="sync"))  # {'value': 1}
print(len(list(app.get_state_history({"configurable": {"thread_id": "d"}}))))            # 3
```

三行分别是输入检查点、步骤检查点与最终检查点。同一次运行改用 `durability="exit"` 时只剩一行。

## 选择哪一层

| 需求 | 用哪层 | 什么时候选 |
|---|---|---|
| 在暂停、审批或崩溃之后继续运行 | Checkpointer | 工作跨越多次调用 |
| 逐步查看发生过什么 | Checkpointer | 历史要用于调试、审计或重放 |
| 分叉一次运行去尝试另一条路径 | Checkpointer | 需要把新分支与原分支对比 |
| 跨对话记住某个用户 | Store | 数据按实体索引，而不是按运行 |
| 按相似度而不是精确键召回 | 配了索引的 Store | 后端已配置 embedder |
| 完全不要持久化 | 都不用 | 图是输入的纯函数 |

两层都需要的图就都配上：checkpointer 跟随对话，store 保存要活过对话的数据。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 报 `Checkpointer requires … 'configurable' keys` | 配了 checkpointer，但运行没有线程 | 传 `{"configurable": {"thread_id": …}}` |
| `get_state` 返回 `values={}` | 该线程从未运行 | 检查 id；新 id 从空开始 |
| 恢复时抛 `RuntimeError` | 编译时没有 checkpointer | 配上 saver 与线程 |
| store 写入在两次运行之间消失 | `InMemoryStore` 活在进程里 | 长期数据改用共享后端 |
| 历史比预期长 | `durability` 保留了每一步 | 用 `prune_thread`，或 `durability="exit"` |
| 两层都配了却只有一层生效 | store 传给了 `RunConfig` 而非 `compile` | 在图编译处设置 |

## 与 LangGraph 互通

| 本库 | LangGraph 1.2.25 |
|---|---|
| `compile(checkpointer=…, store=…)` | 相同 |
| `InMemorySaver`、`SqliteSaver`、`RedisSaver`、`PostgresSaver` | 名称相同 |
| `get_state`、`get_state_history`、`update_state` | 相同 |
| `durability="sync" \| "async" \| "exit"` | 取值相同 |
| `export_checkpoint` / `import_checkpoint` | Rust 侧为 `checkpoint_to_langgraph` |

`interop::checkpoint_to_langgraph` 与 `checkpoint_from_langgraph` 在 JSON 层转换检查点；`msgpack`
feature 再加上 LangGraph 的字节编码。模块文档明确说明：与 LangGraph 自带 msgpack 序列化器的数据库级互操作
并不保证，因此搬运线程请走导出的文档，而不是让两个库直接读写同一张表。

## 下一步

- [Checkpointers](checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](stores.md) — 带命名空间与搜索的跨线程键值记忆
- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
