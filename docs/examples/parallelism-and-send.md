# Parallelism and Send

<p class="subtitle">Two nodes in one super-step, then one task per item.</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

Each `Send` task runs in parallel and the writes merge through the reducer;
`stream_mode="tasks"` reports the start and end of every task.

## Next steps

- [Examples overview](index.md) — the other examples.
