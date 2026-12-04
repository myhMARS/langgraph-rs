# 可视化你的图

<p class="subtitle">把图渲染成 Mermaid、PNG 或 DOT。</p>

`get_graph()` 返回静态结构 —— 节点名、边与分支 —— 不运行任何东西。据此可以渲染 Mermaid 文本、PNG 或
DOT 文件。

## 从构建器到一张图

`get_graph()` 返回构建器记录下来的结构；绘制辅助方法把它变成 Mermaid、PNG 或 DOT。

```mermaid
flowchart LR
    builder["StateGraph<br/>节点与边"] --> compiled["compile()"]
    compiled --> structure["get_graph()<br/>节点、边、条件边"]
    structure --> mermaid["draw_mermaid()"]
    structure --> png["draw_mermaid_png()"]
    structure --> dot["draw_ascii() / to_json()"]
```

## 结构

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_node("double", lambda state: {"n": state["n"] * 2})
graph.add_edge(lg.START, "bump")
graph.add_conditional_edges("bump", lambda state: "double" if state["n"] < 3 else lg.END)
graph.add_edge("double", lg.END)

app = graph.compile()
structure = app.get_graph()
print(sorted(structure.nodes))
# ['__end__', '__start__', 'bump', 'double']
```

## Mermaid

`draw_mermaid()` 返回的图与 LangGraph 的 `draw_mermaid()` 同形，可以直接粘到任何 Mermaid 渲染器
（GitHub、Notion、文档页面）里：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_node("double", lambda state: {"n": state["n"] * 2})
graph.add_edge(lg.START, "bump")
graph.add_conditional_edges("bump", lambda state: "double" if state["n"] < 3 else lg.END)
graph.add_edge("double", lg.END)

mermaid = graph.compile().get_graph().draw_mermaid()
print(mermaid.splitlines()[0])          # ---
print("graph TD;" in mermaid)            # True
print("bump" in mermaid and "double" in mermaid)   # True
```

渲染会列出所有节点与它们之间的静态边。条件边只有在能解析成单一目标时才会出现，和 LangGraph 的渲染器
一致。

## PNG 与 DOT

`draw_png()` 需要 `PATH` 上有 Graphviz 的 `dot`；没有时调用会失败，并在错误信息里指出缺少的程序。
`draw_dot()` 返回 DOT 源码，供自行渲染。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

print(hasattr(app, "draw_png"), hasattr(app, "draw_dot"))   # True True
```

## 子图

`get_subgraphs()` 列出图里嵌入的已编译子图，可以据此递归地画出整棵树。

## 下一步

- [用 Graph API 思考](../thinking-in-graph-api.md) — 决定一张图可读性的五个选择
- [Functional API](../functional-api.md) — 用持久化、中断与流式能力包装普通函数
- [异步](../async.md) — await 异步节点、并发执行 superstep，并安全地取消
