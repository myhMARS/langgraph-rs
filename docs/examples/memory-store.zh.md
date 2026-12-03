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

## 示例说明

- 图用 `store=` 编译后，节点内可以用 `runtime.store`。
- store 以命名空间 + 键寻址，并且活得比线程更久。
- `runtime.store.get(...)` 返回一个文档，`.value` 就是存进去的载荷。

## 变体

用第二个线程再跑一次同一张图：store 挂在编译好的图上、而不是线程上，所以第一次写入的键仍然在。
`from langgraph_rs.config import get_store` 返回同一个对象；没配 store 时返回 `None`。

## 下一步

- [异步节点](async-nodes.md) — await 节点与并发的 super-step
- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
- [与 LangGraph 对照](../comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
