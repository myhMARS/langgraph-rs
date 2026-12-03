# 条件路由

<p class="subtitle">把运行送进循环的路由器。</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges(
    "a", lambda state: "stop" if state["n"] >= 2 else "a"
)
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

## 这个示例展示什么

- 路由器读状态，返回节点名或 `END`。
- 这里循环走两个 super-step，因为第二次自增之后条件才翻转。
- `stop` 是一个真节点，所以运行以一条普通的 `END` 边结束。

## 试试看

把阈值提到 `>= 5`，循环会跑更久；或者让路由器直接返回 `lg.END`，跳过 `stop` 节点。返回空列表也会结束运行；
返回 `None` 在这里同样如此，而 LangGraph 会拒绝 —— 见[兼容性](../compatibility.md)。

## 下一步

- [示例概览](index.md) —— 其他示例。
