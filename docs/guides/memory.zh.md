# 记忆

<p class="subtitle">线程内的短期记忆 vs store 的长期记忆。</p>

"记忆"是两件不同的事，文档里要把它们分开：

- **短期记忆**是一个线程的状态 —— 一段对话、一次进行中的任务。checkpointer 保存它，同一个 `thread_id`
  上的下一次 `invoke` 会接着上次继续。
- **长期记忆**是活过线程的数据 —— 用户偏好、事实、缓存结果。store 保存它，按命名空间组织、可跨线程搜索。

## 两层记忆

checkpointer 保存单个线程的状态；store 保存所有线程都能读的值。一个线程可以同时用到两者。

```mermaid
flowchart LR
    subgraph turn["一个线程"]
        s1["step 1"] --> s2["step 2"] --> s3["step 3"]
    end
    ckpt[("checkpointer<br/>每线程的状态")]
    store[("store<br/>带命名空间的值")]
    s1 -.->|写入| ckpt
    s2 -.->|写入| ckpt
    s3 -.->|写入| ckpt
    s2 -.->|读写| store
    other["另一个线程"] -.->|读取| store
```

清理只会从 checkpointer 里删掉旧的 super-step，不影响 store。

## 短期：线程记得住

```python
import langgraph_rs as lg
from langgraph_rs.graph import MessagesState
from langchain_core.messages import AIMessage

def fake_model(state):
    # 代替 chat model：把用户说的第一句话回显出来
    history = [m.content for m in state["messages"] if m.type == "human"]
    return {"messages": [AIMessage(content=f"you said: {history[0]}")]}

graph = lg.StateGraph(MessagesState)
graph.add_node("model", fake_model)
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "memory"}}

app.invoke({"messages": [("user", "I'm bob")]}, config)
out = app.invoke({"messages": [("user", "what is my name?")]}, config)
print([m.content for m in out["messages"]])
# ["I'm bob", "you said: I'm bob", 'what is my name?', "you said: I'm bob"]
```

第二次调用能看到第一次的消息，是因为 checkpointer 恢复了线程。换一个 `thread_id`，历史就是空的。

消息是最常见的场景，但任何通道都一样 —— checkpointer 保存的是整个状态，不只是对话。

## 长期：store 跨线程记得住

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
print(app.invoke({"user": "ada", "known": 0}, {"configurable": {"thread_id": "t1"}}))
# {'user': 'ada', 'known': 1}
```

换一个**不同的** `thread_id` 再跑一次，计数器会继续增长：数据在 store 里，不在线程里。

## 两者一起用

`compile(checkpointer=..., store=...)` 同时给图两种记忆：checkpointer 负责对话，store 负责要活过对话的
数据。两层机制见[持久化](persistence/index.md)，命名空间、搜索与后端见 [Stores](persistence/stores.md)。

## 清理

短期记忆随线程增长。可选做法：节点里裁剪 `messages` 窗口、`delete_thread` 删除线程、`prune_thread`
只保留最近 N 个检查点。长期记忆用 store 自己的 `delete` 清理。

## 下一步

- [时间旅行](time-travel.md) — 查看线程历史、从检查点重放，或分叉
- [容错](fault-tolerance.md) — 节点失败时的重试、超时与错误处理
- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
