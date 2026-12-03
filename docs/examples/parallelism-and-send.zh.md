# 并行与 Send

<p class="subtitle">一个 super-step 里跑两个节点，然后按元素扇出任务。</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

`Send` 的每个任务并行执行，写入按 reducer 合并；`stream_mode="tasks"` 可以看到每个任务的开始/结束。

## 下一步

- [示例概览](index.md) —— 其他示例。
