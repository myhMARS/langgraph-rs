# 路由

节点只负责返回写入，"下一步跑谁"由边决定。

## 静态边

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

## 条件边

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

## `Command`：一次完成"写状态 + 跳转"

节点返回 `Command` 可以同时写状态并指定下一个节点，不必再挂边：

```python
import langgraph_rs as lg

def start(state):
    return lg.Command(update={"value": 1}, goto="b")

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", start)
graph.add_node("b", lambda state: {"value": state["value"] + 10})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 11}
```

`Command(goto=...)` 也接受列表；`Command(graph=...)` 用于从子图跳回父图。

## `Send`：带独立输入的扇出

`Send` 为每个元素启动一个任务，每个任务有自己的输入状态 —— 这是遍历动态列表的方式。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

扇出任务并行执行，写入经 reducer 合并，所以最终列表顺序由 reducer 决定、而不是完成顺序。
`stream_mode="tasks"` 能看到每个任务的开始与结束。

## 未知目标

路由到不存在的节点时，引擎会丢弃该路由并在 stderr 打一条警告（`routed to unknown node ...;
ignoring it`），运行带着已有写入正常结束 —— 与 LangGraph 一致。

## 循环与递归上限

路由回自身就构成循环；步数预算用尽时引擎抛 `GraphRecursionError`，并报告当时的状态。可以在单次
运行里用 `config["recursion_limit"]` 提高预算。

## 另见

- [中断与恢复](interrupts.md) —— 暂停路由出来的运行。
- [示例 §3、§7](../examples/index.md) —— 路由循环与 `Send` 扇出。