# 记忆

<p class="subtitle">线程内的短期记忆 vs store 的长期记忆。</p>

"记忆"是两件不同的事，文档里要把它们分开。**短期记忆**是一个线程的状态 —— 一段对话、一次进行中的任务
—— 由 checkpointer 保存，同一个 `thread_id` 上的下一次 `invoke` 会恢复它。**长期记忆**是活过线程的数据
—— 用户偏好、事实、缓存结果 —— 由 store 按命名空间保存。

这个划分不是为了整齐。一段"忘了昨天"的对话是有意使用短期记忆；一份跟随用户跨越多次对话的画像属于长期
记忆。选错层的后果要么是上下文泄漏，要么是对话记不住自己上一轮说过什么。

## 两种记忆

checkpointer 恢复一个线程的状态；store 回答的是"某个实体"的问题，而问这个问题的线程有很多。

<figure class="dg">
--8<-- "snippets/diagrams/mem-layers.zh.svg"
<figcaption><strong>图 1。</strong>线程的 checkpointer 在多次调用之间恢复状态，store 保存任何线程都能读写的、属于实体的事实。</figcaption>
</figure>

左栏是同一线程的两次调用：第二次从第一次写下的检查点开始。右栏是另外两个线程读写同一批命名空间文档 ——
不涉及检查点，也不会记录这次运行的任何东西。一个节点可以在同一个 super-step 里同时触及两栏，这正是带用户
画像的对话 agent 的常见形态。

## 短期记忆：线程

checkpointer 保存的是整个状态，因此消息和其它通道一样会累积。线程上的第二次调用从第一次留下的状态开始。

```python
import langgraph_rs as lg
from langgraph_rs.graph import MessagesState
from langchain_core.messages import AIMessage

def fake_model(state):
    # 代替 chat model：把用户说的第一句话回显出来
    history = [m.content for m in state["messages"] if m.type == "human"]
    return {"messages": [AIMessage(content=f"echo: {history[0]}")]}

graph = lg.StateGraph(MessagesState)
graph.add_node("model", fake_model)
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "memory"}}

app.invoke({"messages": [("user", "I am bob")]}, config)
out = app.invoke({"messages": [("user", "what is my name")]}, config)
print([m.content for m in out["messages"]])
# ['I am bob', 'echo: I am bob', 'what is my name', 'echo: I am bob']
```

第二次调用能看到第一次的消息，是因为 checkpointer 恢复了线程。换一个 `thread_id`，历史就是空的。消息是最
常见的场景，但每个通道行为一致：checkpointer 保存整个状态，不只是对话记录。

短期记忆随线程结束而结束。`delete_thread` 删除它，`prune_thread` 只保留最近 N 个检查点，内存 saver 则在
进程退出时丢掉全部。

## 长期记忆：store

store 按命名空间索引，而不是按运行索引。一个线程写下的值，下一个线程能读，隔天新开的线程也能读。

```python
import langgraph_rs as lg

def remember(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    return {"known": len(list(runtime.store.search(("users",))))}

graph = lg.StateGraph({"user": "last_value", "known": "last_value"})
graph.add_node("remember", remember)
graph.add_edge(lg.START, "remember")
graph.add_edge("remember", lg.END)

app = graph.compile(store=lg.InMemoryStore())

first = app.invoke({"user": "ada", "known": 0}, {"configurable": {"thread_id": "t1"}})
second = app.invoke({"user": "grace", "known": 0}, {"configurable": {"thread_id": "t2"}})
print(first["known"], second["known"])          # 1 2
```

两个不同的线程，计数器却在增长：数据在 store 里，不在任何一个线程里。这里的 `thread_id` 并不重要 ——
没有 checkpointer 时，运行本身不被持久化。

只要后端还在，长期记忆也能活过线程删除与一次部署。代价是没有东西会自动清理它：store 会一直增长，直到
`delete` 或 TTL 把它收回。

## 在一张图里同时使用

同时配两层的图既有按线程的状态，也有共享的 store；节点各取所需：`state` 读线程，`runtime.store` 读实体。

```python
import langgraph_rs as lg

def greet(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    seen = runtime.store.get(("users",), state["user"])
    return {"reply": f"hello {seen.value['name']}"}

graph = lg.StateGraph({"user": "last_value", "reply": "last_value"})
graph.add_node("greet", greet)
graph.add_edge(lg.START, "greet")
graph.add_edge("greet", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), store=lg.InMemoryStore())
first = {"configurable": {"thread_id": "t1"}}
second = {"configurable": {"thread_id": "t2"}}

print(app.invoke({"user": "ada", "reply": None}, first))    # {'reply': 'hello ada', ...}
print(app.invoke({"user": "ada", "reply": None}, second))   # {'reply': 'hello ada', ...}
```

两次调用输出同样的回复，因为 store 是共享的。两个线程各自保留独立状态：`get_state(first)` 与
`get_state(second)` 返回两份互不相干的快照。对话的连续性来自第一层，跨对话的知识来自第二层。

## 选择记忆层

| 需求 | 用哪层 | 什么时候选 |
|---|---|---|
| 继续同一段对话 | Checkpointer | 每一轮都是同一线程上的独立调用 |
| 恢复审批或中断 | Checkpointer | 运行停下后需要在之后继续 |
| 查看或重放发生过什么 | Checkpointer | 每一步都要能在事后检查 |
| 在新对话里认出同一个用户 | Store | 数据属于实体，而不是属于运行 |
| 按相似度召回文档 | 配索引的 Store | 按语义搜索而不是按键 |
| 缓存耗时的计算结果 | 带 TTL 的 Store | 值可复用，也应当过期 |
| 在多个 agent 之间共享事实 | Store | 多张图读同一个命名空间 |

对话 agent 通常两层都要：checkpointer 承载当前线程的记录，store 承载画像与学到的偏好。批处理流水线可能只
需要 checkpointer，无状态的查询服务可能只需要 store。

## 让记忆有界

短期记忆随线程增长，长期记忆随实体增长，两者都需要策略。

- **在节点里裁剪。** 保留一个消息窗口 —— 例如最近二十条 —— 把截断后的列表写回 `messages` 通道。
- **裁剪检查点链。** `prune_thread(thread_id, keep_last)` 丢掉旧检查点；时间旅行在切口之前失效。
- **删除线程。** `delete_thread(thread_id)` 删除整条链，不影响 store。
- **让 store 条目过期。** 支持 TTL 的后端会在期限之后丢弃条目；否则对不再需要的键调用 `delete`。

把较早的轮次汇总成一条消息属于状态编辑：通过 `update_state` 写入摘要，或在一个替换窗口的节点里生成它。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 换一个线程后什么都不记得 | 每个线程各有自己的链 | 把该事实移到 store |
| 两个用户共享了上下文 | 两次运行用了同一个 `thread_id` | 按对话派生线程 id |
| 新对话叫不出用户名字 | 名字只存在线程状态里 | 第一轮就写进 store |
| 状态无限增长 | 消息只追加、从不裁剪 | 保留窗口，或裁剪链 |
| 重启之后 store 数据消失 | `InMemoryStore` 是进程内的 | 换成持久后端 |
| `delete_thread` 之后 `get_state` 为空 | 链已被删除 | 保留线程，或接受这次重置 |
| 裁剪之后重放失败 | 那个检查点已被裁掉 | 只裁剪时间旅行不再需要的部分 |

## 下一步

- [时间旅行](time-travel.md) — 查看线程历史、从检查点重放，或分叉
- [流式输出](streaming.md) — 流式输出状态更新、自定义事件、模型 token 与工具调用
- [事件流](event-streaming.md) — 用类型化投影替代原始数据块的运行对象
