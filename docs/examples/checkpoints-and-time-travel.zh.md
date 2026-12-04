# 检查点与时间旅行

<p class="subtitle">重放一个线程，并从更早的步骤分叉。</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

# 历史按新→旧排列，metadata["step"] 是当时的步数
print([(row.metadata["step"], row.values) for row in app.get_state_history(config)])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

# 从某个检查点分叉：先拿到它的 id，再带 checkpoint_id 重跑
row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "h", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(app.invoke({"value": 10}, fork))            # {'value': 11}
```

## 这张图，以及它留下的时间线

```mermaid
flowchart LR
    start(["START"]) --> a["step a"]
    a --> b["step b"]
    b --> c["step c"]
    c --> finish(["END"])
    a -.->|检查点| h1[("step 1")]
    b -.->|检查点| h2[("step 2")]
    c -.->|检查点| h3[("step 3<br/>最新")]
    h2 -.->|重放或分叉| b
```

## 示例说明

- 历史是新的在前；`metadata["step"]` 说明这一行由哪个 super-step 产生。
- 重放某个检查点，就是从那个点带着当时的状态再跑一遍。
- 分叉是用旧的 `checkpoint_id` 开一次新运行，原线程不受影响。

## 变体

打印每行的 `.next`，看当时下一步被调度成什么。`update_state(..., as_node=...)` 会移动这个指针，这正是
代码变更后给线程重新定向的办法。

## 下一步

- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
- [记忆与 store](memory-store.md) — 活得比线程更久的事实
- [异步节点](async-nodes.md) — await 节点与并发的 super-step
