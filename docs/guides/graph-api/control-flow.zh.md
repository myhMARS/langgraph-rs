# 组合顺序、分支与循环

<p class="subtitle">顺序、分支、循环与递归上限。</p>

边决定下一步跑谁：静态边用于串行与扇出，条件边用于分支与循环，递归上限是循环的护栏。


节点只负责返回写入，"下一步跑谁"由边决定。

### 静态边

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
```

`START` / `END` 是哨兵：从 `START` 出发的边是入口（多于一条就并行），指向 `END` 的边结束该分支。

### 条件边

路由函数是关于状态的纯函数，返回一个目标、一组目标（并行）或 `Route` / `Send`。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)

graph.add_conditional_edges("a", lambda state: "stop" if state["n"] >= 2 else "a")
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

第三个参数把**符号键**映射到真实目标，让路由函数不必知道节点名：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_conditional_edges("a", lambda state: "go_b", {"go_b": "b"})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

路由到不存在的节点时，引擎会丢弃该路由并在 stderr 打一条警告（`routed to unknown node ...;
ignoring it`），运行带着已有写入正常结束 —— 与 LangGraph 一致。

## 下一步

- [使用 Send 与 Command](send-command.md) —— 带数据的路由。
- [配置节点](nodes.md) —— 重试、超时与缓存。
- [工作流与智能体](../workflows-and-agents.md) —— 这些边产生的形状。
