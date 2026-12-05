# 时间旅行

<p class="subtitle">查看线程历史、从检查点重放，或分叉。</p>

每个产生了检查点的 super-step 都可以被查看、重放或分叉。这就是时间旅行：线程的历史是一条可寻址的链，
而不只是"最新状态"。同一套机制支撑着调试、"换一个输入再试一次"与审计追踪。

线程并不是一份被反复覆盖的状态，而是一串检查点，每个都有 id、父节点和某一步之后的值 —— 每个 id 都可以成为
一次新运行的起点。

## 线程是一条时间线

每个 super-step 追加一个检查点，因此线程是一条时间线，有一个最新条目，身后是一串父节点。重放从其中某个
检查点重新执行；分叉先写入修改后的状态，再让原分支保持完整。

<figure class="dg">
--8<-- "snippets/diagrams/travel-branch.zh.svg"
<figcaption><strong>图 1。</strong>较早步骤的检查点可以成为第二条分支的根：原路径保留，新路径在其旁生长。</figcaption>
</figure>

上面一行是原始运行。下面一行从 step 0 出发，带着打过补丁的状态，生成的步骤各有自己的 id 与 `parent_id`。
没有任何内容被改写：两条路径都可读，最新的检查点是最后运行的那条分支的头部。

`get_state_history` 按最新在前返回，每行的 `metadata` 里都带 `step`。

## 查看历史

`get_state_history` 按新→旧返回。每一行是一个 `StateSnapshot`，带状态值、`next` 节点、步数与检查点 id。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "history"}}
app.invoke({"value": 0}, config)

for row in app.get_state_history(config):
    print(row.metadata["step"], row.values, row.next)
# 1 {'value': 1} ()
# 0 {'value': 0} ('inc',)
# -1 {} ('__start__',)
```

step `-1` 是播种的输入，step `0` 是节点执行之前的状态，step `1` 是完成的运行。`limit=` 与 `before=`
用于翻页，避免一次性物化整条长线程；`before` 是排他的。

## 从检查点重放

传入检查点 id 且**不带输入**，就是从那个点重跑。其后的节点会再次执行 —— 包括模型调用、API 请求与副作用
—— 结果作为该线程上的一个新分支。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "replay"}}
app.invoke({"value": 0}, config)

row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
replay = {"configurable": {
    "thread_id": "replay",
    "checkpoint_id": row.config["configurable"]["checkpoint_id"],
}}
print(app.invoke(None, replay))                 # {'value': 1}
```

状态来自检查点，而不是来自调用方。这正是输入为 `None` 的原因：重放是"再跑一遍"，不是"用新数据跑一遍"。
更早的行都保留，重放的运行在它们之后追加自己的步骤。

## 带状态修改的分叉

同样的调用**带输入**时会先合并输入，再运行，于是可以探索另一条路径。

<figure class="dg">
--8<-- "snippets/diagrams/travel-replay-fork.zh.svg"
<figcaption><strong>图 2。</strong>重放使用存下的状态，分叉先把调用输入合并进去；两者都追加到同一条线程。</figcaption>
</figure>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "fork"}}
app.invoke({"value": 0}, config)

row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {
    "thread_id": "fork",
    "checkpoint_id": row.config["configurable"]["checkpoint_id"],
}}
print(app.invoke({"value": 10}, fork))           # {'value': 11}
print(len(list(app.get_state_history(config))))  # 6 —— 原分支与分叉
```

打补丁的运行从 `{'value': 10}` 出发，自增一次，追加三行。历史现在有六行，并且有两个 step 1 的行，每条分支
一个：原始完成的运行与分叉的输入。`get_state` 返回最新的头部，也就是分叉。

## 重放与分叉的区别

| 目标 | 调用 | 什么时候选 |
|---|---|---|
| 用同样的状态重跑同样的步骤 | `invoke(None, config_with_checkpoint_id)` | 失败、错误答案或节点实现变更后需要重试 |
| 从较早的点尝试不同输入 | `invoke(input, config_with_checkpoint_id)` | 需要把另一条路径与原路径对比 |
| 修改状态并从头部继续 | `update_state(config, values, as_node=…)` | 线程只应保留一条路径 |
| 回答一个待处理的中断 | `Command(resume=…)` | 线程处于暂停，而不是已结束 |

重放与分叉都不会改动更早的检查点，因此分叉从不会销毁原始尝试的证据。两者也都不改写历史：线程只会增长。

## 跨过中断重放

跨过暂停点重放会重跑那个中断节点，`interrupt()` 会再次抛出，运行停下来等新的答案。这是刻意的：暂停发生在
节点**内部**，而节点会从头重跑，上一次的答案不会被复用。

要回答一个已暂停的线程而不是重跑它，就去恢复它 —— checkpointer 已经保存了待执行任务。机制见
[中断](interrupts.md)。

## 不改历史、只改状态

`update_state` 在线程头部追加一个检查点，而不是从旧点分叉。没有任何节点重跑：写入被合并，存下一个
`source="update"` 的检查点，下一次调用从那里开始。完整机制见
[Checkpointers](persistence/checkpointers.md)。

## Rust 侧

Rust crate 提供同样的操作，线程与检查点 id 是分开的字符串参数：

| 调用 | 作用 |
|---|---|
| `get_state_at(thread, checkpoint_id)` | 某个检查点的快照 |
| `get_state_history(thread)` | 所有行，最新在前 |
| `get_state_history_filtered(thread, before, limit)` | 链上的一页 |
| `replay_from(thread, checkpoint_id)` | 从检查点重跑，不带恢复值 |
| `resume_from(thread, checkpoint_id, value)` | 从检查点重跑并喂入待处理中断 |
| `resume_with_updates(thread, value, updates)` | 回答中断并在继续前打补丁 |
| `update_state_at(thread, checkpoint_id, updates, as_node)` | 在某个检查点上编辑 |

`resume_from` 从指定检查点出发，把恢复值交给待执行的节点，这是 Rust 里回答一次旧暂停的方式；
`replay_from` 是同一个调用但不带值。`update_state_at` 在某个检查点上编辑，而不是在头部追加；
`resume_with_updates` 在继续之前先给状态打补丁。

## 子图

子图有自己的检查点命名空间，因此它的历史可以按命名空间读取与分叉。父级的 `checkpoint_ns` 用来选中它，
`get_subgraphs()` 列出编译图的子图。边界规则见[子图](subgraphs.md)。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| `invoke(None, …)` 什么都没重放 | config 里没有 `checkpoint_id` | 显式指定检查点 |
| 重放意外改掉了最新状态 | 重放的运行成了新头部 | 按 id 读分支，或有意识地分叉 |
| 分叉之后原结果不见了 | 回滚了线程，而不是分叉 | 从检查点分叉，不要编辑过去 |
| 重放重复支付或发信 | 节点重复了副作用 | 用上一步写入的状态保护副作用 |
| 历史比预期短 | `prune_thread` 删掉了旧行 | 只裁剪时间旅行不再需要的部分 |
| 旧检查点 id 被拒绝 | 该行被裁剪或线程被删除 | 保留需要可重放的 id |
| 重放又在同一个节点暂停 | 中断写在节点内部 | 改为恢复已暂停的线程 |

## 下一步

- [流式输出](streaming.md) — 流式输出状态更新、自定义事件、模型 token 与工具调用
- [事件流](event-streaming.md) — 用类型化投影替代原始数据块的运行对象
- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
