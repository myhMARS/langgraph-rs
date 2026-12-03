# Memory and stores

<p class="subtitle">Facts that outlive the thread.</p>

```python
import langgraph_rs as lg

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = lg.StateGraph({"hit": "last_value"})
graph.add_node("n", use_store)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"hit": 0}))                     # {'hit': 1}
```

Inside a node you can also `from langgraph_rs.config import get_store` (it returns `None` when no
store is configured). `runtime.store` implements the `BaseStore` protocol (`batch`, `abatch`,
`isinstance`).

## Next steps

- [Examples overview](index.md) — the other examples.
