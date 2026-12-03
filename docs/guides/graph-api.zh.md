# Graph API

一张图由三部分组成：**状态**（共享快照）、**节点**（读取状态并返回写入的函数）和**边**（决定下一步
跑谁）。本页把三者讲全，外加两种覆盖路由的手段（`Command`、`Send`）。

## 图与 super-step

执行以 **super-step** 为单位推进：一步里被调度的节点全部执行、写入合并进状态，然后边才决定下一步。
同一个 super-step 内的节点并行执行；串行的节点分属不同的 super-step。没有节点被调度时运行结束。

这个边界也正是被检查点、被流式、被中断的粒度 —— 所以"在两个 super-step 之间暂停"就等于"一步的节点
合并完之后暂停"。

## 状态

状态由若干具名**通道（channel）**组成。节点从不修改状态，它返回**写入（write）**，引擎按该通道的规则
把写入合并进去。

```python
import langgraph_rs as lg

# dict 形式：通道名 -> 合并策略
graph = lg.StateGraph({
    "value": "last_value",   # 默认：最新写入生效
    "items": "append",       # 列表：每次写入追加
    "total": "add",          # 数字：写入累加
    "messages": "messages",  # LangChain 消息列表，按 id 合并
})
```

`TypedDict` + `Annotated` 的写法等价：

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

class State(TypedDict, total=False):
    value: int                                  # 默认为 last_value
    items: Annotated[list, operator.add]        # 任意可调用对象都能做 reducer
    total: Annotated[int, operator.add]

graph = lg.StateGraph(State)
```

可用策略：`last_value`、`any_value`、`ephemeral_value`、`untracked_value`、`topic`（累积列表）、
`append`、`add`、`messages`、`named_barrier`、`delta`、`last_value_after_finish`、`overwrite`。
直接传 Python 函数时，它会被当作二元 reducer `(current, incoming) -> merged`。

### 写入如何合并

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)

print(graph.compile().invoke({"items": ["a"]}))   # {'items': ['a', 'b']}
```

有两条值得记住的规则：

1. **提交的输入也会走 reducer。** `invoke({"items": ["a"]})` 会把 `["a"]` 从通道的空值开始折叠，所以
   `add_messages` 通道在第一次调用时就能按 id 去重。
2. **写到未声明通道的写入会被忽略**（对于声明式 schema），与 LangGraph 一致；Rust 里
   `StateSchema::dynamic()` 的 schema 则是宽容的。

聚合类通道从类型的空值开始，与 LangGraph 一致：未写入的 `Annotated[list, operator.add]` 是 `[]`，
`Annotated[int, operator.add]` 是 `0`。

### 消息

`messages` 就是 `add_messages` reducer：写入被追加，同 id 的消息就地替换，`RemoveMessage` 按 id 删除。

```python
import langgraph_rs as lg
from langgraph_rs.graph.message import add_messages, RemoveMessage
from langchain_core.messages import AIMessage

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("reply", lambda state: {"messages": [AIMessage(content="hi")]})
graph.add_edge(lg.START, "reply")
graph.add_edge("reply", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello")]})
print([m.type for m in out["messages"]])          # ['human', 'ai']
```

节点返回 `{"messages": [RemoveMessage(id="…")]}` 可以删除消息，返回同 id 的消息则替换它。

### topic 与屏障

- `topic` 累积写入但可整体读取；大多数图用的是列表形式的 `append`。
- `named_barrier` 等到每个具名写者都写过一次才放行 —— 适合做扇入汇合。

### 输入层与输出层

图可以声明比内部状态更窄的输入与输出：

```python
import langgraph_rs as lg

graph = lg.StateGraph({}, input_schema=["a"], output_schema=["b"])
graph.add_node("inc", lambda state: {"b": state["a"] + 1})
graph.set_entry_point("inc")
graph.set_finish_point("inc")

print(graph.compile().invoke({"a": 1, "c": 9}))   # {'b': 2}
```

`c` 在入口被丢弃，节点写入的通道在内部保留，最终只返回 `b`。

### 私有通道

`private_schema=[...]` 把通道标记为内部：`invoke` 不返回它们，快照的 values 里也看不到。

## 边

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

## 循环与递归上限

路由回自身就构成循环；步数预算用尽时引擎抛 `GraphRecursionError`，并报告当时的状态。可以在单次
运行里用 `config["recursion_limit"]` 提高预算。

## 下一步

- [持久化](persistence.md) —— 把每个 super-step 的产物存下来。
- [中断与恢复](interrupts.md) —— 在 super-step 之间暂停，带着答案继续。
- [子图](subgraphs.md) —— 把编译好的图当作节点。