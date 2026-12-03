# 使用 Send 与 Command

<p class="subtitle">用 `Command` 带状态更新地跳转，或用 `Send` 扇出。</p>

覆盖路由的两种方式：`Command` 一次返回值里同时写状态并跳转，`Send` 为每个元素扇出一个带独立输入的任务。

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

graph = lg.StateGraph({"items": "append"})            # (1)!
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(                          # (2)!
    "src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

1. 一个 super-step 里被多个worker写的通道需要 reducer；`append` 负责拼接。
2. 路由器为每个元素返回一个 `Send`。每个携带 `{"i": i}`，它就是该worker的状态。

!!! note "顺序由 reducer 决定，不是完成顺序"

    扇出任务并行执行，写入经 reducer 合并。`stream_mode="tasks"` 能看到每个任务的开始与结束。

## 循环与递归上限

路由回自身就构成循环；步数预算用尽时引擎抛 `GraphRecursionError`，并报告当时的状态。可以在单次
运行里用 `config["recursion_limit"]` 提高预算。

## 下一步

- [配置节点](nodes.md) —— 重试、超时与缓存。
- [子图](../subgraphs.md) —— 把编译好的图当作节点。

- [持久化](../persistence/index.md) —— 把每个 super-step 的产物存下来。
- [中断与恢复](../interrupts.md) —— 在 super-step 之间暂停，带着答案继续。
- [子图](../subgraphs.md) —— 把编译好的图当作节点。
