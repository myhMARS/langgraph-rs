# 时间旅行

<p class="subtitle">查看线程历史、从检查点重放，或分叉。</p>

每个产生了检查点的 super-step 都可以被查看、重放或分叉。这就是时间旅行：线程的历史是一条可寻址的链，
而不只是"最新状态"。

## 线程是一条时间线

每个 super-step 写一个检查点。重放会从某个检查点重新执行；分叉则在修改后的状态上开出新分支，原分支不受影响。

```mermaid
flowchart LR
    s0["step 0<br/>输入"] --> s1["step 1"]
    s1 --> s2["step 2"]
    s2 --> s3["step 3<br/>最新"]
    s1 --> f1["分叉：step 2'<br/>修改后的状态"]
    f1 --> f2["分叉：step 3'"]
    replay["从 step 1 重放"] -.-> s1
```

`get_state_history` 按最新在前的顺序返回检查点，每行的 `metadata` 里都带 `step`。

## 查看历史

`get_state_history` 按新→旧返回。每一行是一个 `StateSnapshot`，带状态值、`next` 节点、步数和检查点 id。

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
# -1 {}          ('__start__',)
```

`limit=` 与 `before=`（检查点 id）用于翻页，避免一次性物化整条长历史。

## 从检查点重放

传入检查点 id 且**不带输入**，就是从那个点重跑：其后的节点会再次执行（包括模型调用、API 请求），结果
作为该线程上的一个新分支。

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
print(app.invoke(None, replay))                 # 从 step 0 重放 "inc"
```

## 带状态修改的分叉

同样的调用**带输入**时会先打补丁，于是可以探索另一条路径：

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
print(app.invoke({"value": 10}, fork))          # {'value': 11}
print(len(list(app.get_state_history(config)))) # 两条分支都保留
```

## 重放会重新触发中断

跨过暂停点重放会重跑那个中断节点，`interrupt()` 会再次抛出，运行停下来等新的答案。这是刻意的：暂停发生
在节点**内部**，而节点会从头重跑。

## 子图

子图有自己的命名空间，因此它的检查点可以按命名空间查看和分叉。`get_state(..., subgraphs=True)` 能拿到
它们，详见[子图](subgraphs.md)。

## 不改历史、只改状态

如果只是想改状态并继续向前，用 `update_state(config, values, as_node=...)` 写一个新的检查点即可，不需要
从旧点分叉。完整的线程机制见[持久化](persistence/index.md)。

## 下一步

- [子图](subgraphs.md) — 把编译好的图当作节点，拥有自己的命名空间
- [工作流与智能体](workflows-and-agents.md) — 六种编排形状，每种都是一个完整程序
- [用 Graph API 思考](thinking-in-graph-api.md) — 决定一张图可读性的五个选择
