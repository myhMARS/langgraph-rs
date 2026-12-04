# 使用 Send 与 Command

<p class="subtitle">用 `Command` 带状态更新地跳转，或用 `Send` 扇出。</p>

覆盖路由的两种方式：`Command` 一次返回值里同时写状态并跳转，`Send` 为每个元素扇出一个带独立输入的任务。

## 让运行前进的两种方式

`Command` 在同一个返回值里写入状态并选定下一个节点；`Send` 则启动同一节点的多份副本，各自带独立输入。

```mermaid
flowchart LR
    subgraph command["Command"]
        a["节点 a"] -->|"写入状态，跳转到 b"| b["节点 b"]
    end
    subgraph send["Send"]
        d["分发"] -->|"Send worker，块 1"| w1["worker<br/>块 1"]
        d -->|"Send worker，块 2"| w2["worker<br/>块 2"]
        w1 --> join["汇合"]
        w2 --> join
    end
```

从**节点**返回的 `Command` 会推动运行；同样的对象从**路由**返回时没有承载它的通道，因此会被忽略并给出警告。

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

## `Command` 的细节

`goto` 接受节点名、名字的**列表**（同一步扇出）或 `END`。`update` 在跳转之前应用，所以目的地能看到它。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("start", lambda state: lg.Command(update={"seen": ["start"]}, goto=["x", "y"]))
graph.add_node("x", lambda state: {"seen": ["x"]})
graph.add_node("y", lambda state: {"seen": ["y"]})
graph.add_edge(lg.START, "start")
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(sorted(graph.compile().invoke({"seen": []})["seen"]))   # ['start', 'x', 'y']
```

不带 `goto` 的 `Command` 就是一次更新，之后仍走静态边：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: lg.Command(update={"v": 1}))
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

print(graph.compile().invoke({"v": 0}))          # {'v': 1}
```

`Command(goto=lg.END)` 在节点内部结束分支 —— 这就是节点自己判断"到此为止"而不需要路由器的方式。

## `Send` 的细节

payload 必须是 JSON 对象 —— 它成为 worker 的完整状态，没有可以合并的对象：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(lg.START, lambda state: [lg.Send("w", 5)])
graph.add_edge("w", lg.END)

try:
    graph.compile().invoke({"items": []})
except RuntimeError as error:
    print(error)      # ... Send toward `w` needs a JSON object arg, found `5`
```

每个 `Send` 都是同一个 super-step 里的独立任务，所以一百个 `Send` 是一百个并行任务，不是循环。

## 用 `Command` 还是 `Send`？

| 情况 | 用什么 |
|---|---|
| 节点知道下一步去哪，且跳转取决于它刚写了什么 | `Command(goto=...)` |
| 下一批任务的数量在运行时才确定（对列表做 map） | 每个元素一个 `Send(...)` |
| 下一步固定 | 普通边 |
| 下一步取决于状态、但不写任何东西 | 路由器（`add_conditional_edges`） |

从**路由器**（而不是节点）返回 `Command` 时，两侧都会在 stderr 上给出警告并忽略它 —— 路由没有承载更新的
通道。请改为从节点返回。

## 下一步

- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
- [用 Graph API 思考](../thinking-in-graph-api.md) — 决定一张图可读性的五个选择
