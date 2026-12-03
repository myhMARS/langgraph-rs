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

## 下一步

- [示例概览](index.md) —— 其他示例。
