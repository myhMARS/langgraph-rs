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

## 一条边可以有几种形状

普通边连接两个节点，条件边在若干目标中选择一个，`Send` 则用不同输入启动同一个节点的多份副本。

```mermaid
flowchart LR
    subgraph plain["静态边"]
        a1["a"] --> b1["b"]
    end
    subgraph branch["条件边"]
        a2["路由"] --> b2["b"]
        a2 --> c2["c"]
    end
    subgraph fanout["Send 扇出"]
        a3["分发"] --> b3["worker 1"]
        a3 --> c3["worker 2"]
        b3 --> d3["汇合"]
        c3 --> d3
    end
```

## 扇出与汇合

从 `START` 出发的两条边把两个节点排进同一个 super-step；再次汇合的边就是 join。有多个入边的节点只跑
**一次**，而且是在这一步的所有父节点都写完以后 —— 所以它看到的是合并后的状态，不是某一个父节点的视角。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": lambda left, right: left + right})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("join", lambda state: {"seen": ["join"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")
graph.add_edge("b", "join")
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b', 'join']}
```

## 从 `START` 路由

条件边可以从 `START` 出发，入口本身因此变成动态的：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "append"})
graph.add_node("x", lambda state: {"kind": ["x"]})
graph.add_node("y", lambda state: {"kind": ["y"]})
graph.add_conditional_edges(lg.START, lambda state: "x", {"x": "x", "y": "y"})
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(graph.compile().invoke({"kind": []}))       # {'kind': ['x']}
```

## 递归上限

每次运行都有步数预算：默认 **10007** 个 super-step，与 LangGraph 相同。永不结束的循环会抛
`GraphRecursionError`，而不是一直挂着：

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

try:
    graph.compile().invoke({"n": 0})
except GraphRecursionError as error:
    print("recursion limit hit")            # 错误信息里会写明上限
```

单次运行的预算：

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

try:
    graph.compile().invoke({"n": 0}, {"recursion_limit": 5})
except GraphRecursionError:
    print("stopped at 5 steps")             # 长图需要时再调高
```

`compile(recursion_limit=...)` 给这张图的每次运行设默认值。

## 路由非法时

| 情况 | 结果 |
|---|---|
| 路由器返回的名字不在 `path_map` 里 | `RuntimeError: invalid route from 'a': router returned 'c' which is not present in the path map` |
| 路由器返回从未添加过的节点 | stderr 上一条警告，运行带着已有写入正常结束 |
| 路由器返回 `None` | 两侧都抛 `ValueError: Branch did not return a valid destination` |

所以 `path_map` 形式是更严格的选择：它在决策点就抓住拼写错误，而不是悄悄结束运行。

## 下一步

- [使用 Send 与 Command](send-command.md) — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
