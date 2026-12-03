# 记忆与 store

<p class="subtitle">活得比线程更久的事实。</p>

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

节点里也可以 `from langgraph_rs.config import get_store` 直接取（未配置 store 时返回 `None`）。
`runtime.store` 兼容 `BaseStore` 协议（`batch` / `abatch` / `isinstance`）。

## 下一步

- [示例概览](index.md) —— 其他示例。
