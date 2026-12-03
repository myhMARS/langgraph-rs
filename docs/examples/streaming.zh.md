# 流式观察一次运行

<p class="subtitle">同一次运行，用 values、updates、custom 数据块观察。</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

节点内还可以用 `lg.custom(...)` 发自定义事件，用 `stream_mode="custom"` 消费；`messages` 模式按 token 发放。

## 下一步

- [示例概览](index.md) —— 其他示例。
