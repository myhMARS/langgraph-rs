# 定义与更新状态

<p class="subtitle">声明通道、reducer、消息与 schema 分层。</p>

状态是一组带合并规则的具名通道；节点返回写入，引擎把它们折叠进通道。本页讲如何声明通道、内置策略、
消息通道，以及输入/输出层。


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

### DeltaChannel

`DeltaChannel` 每个 superstep 只折叠一个写入批次，并且每 `snapshot_frequency` 次更新才写完整快照：

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg
from langgraph_rs.channels import DeltaChannel

class State(TypedDict):
    items: Annotated[list, DeltaChannel(operator.add, list, snapshot_frequency=2)]

graph = lg.StateGraph(State)
graph.add_node("add", lambda state: {"items": [1]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"items": []}, {"configurable": {"thread_id": "t"}}))
```

reducer 每个 superstep 收到一次 `(current, list_of_writes)`，而不是每个节点写入调用一次。
两次快照之间，检查点省略该通道，把本步写入存进 `delta_writes`；`get_state` /
`get_state_history` 从最近快照开始重放这些写入，`counters_since_delta_snapshot` 报告
`[updates, supersteps]`。快照使用 LangGraph 的 `_DeltaSnapshot` msgpack ext 类型 7，SQLite/custom
saver 会把 delta 写入发布成 write 行，所以 LangGraph 读取时也能重建相同的值。Python 通道对象还实现
`update`、`get`、`is_available` 和 `checkpoint()`（返回 `MISSING`）。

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
- `add_edge([sources], target)` 会自动创建 `join:<sources>:<target>` 屏障；即使 sources 分属不同
  superstep，target 也只运行一次。
- `NamedBarrierValueAfterFinish` 使用同一套 seen 集合，但要等图结束才可用。请配合 deferred
  join 目标使用：

```python
from typing import Annotated, TypedDict
from langgraph_rs.channels.named_barrier_value import NamedBarrierValueAfterFinish

class State(TypedDict):
    joined: Annotated[None, NamedBarrierValueAfterFinish(str, {"a", "b"})]
    value: int
```

终止检查点里 `joined=None`；在那之前该通道不会出现在节点输入中，`stream_mode="tasks"` 的触发名是
`join:a+b:target`。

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

## 一次写入如何到达通道

节点返回"通道到值"的映射。每个值先经过该通道的规则，合并后的状态才对下一个 super-step 可见。

```mermaid
flowchart LR
    node["节点返回<br/>value + 1、items + [x]"] --> split{"按通道分开"}
    split --> last["last_value<br/>替换"]
    split --> append["append<br/>拼接"]
    split --> add["add<br/>求和"]
    split --> msgs["messages<br/>按 id 合并"]
    last --> merged["合并后的状态<br/>供下一步使用"]
    append --> merged
    add --> merged
    msgs --> merged
```

没人写过的通道保留声明的默认值，因此节点读状态时不会遇到缺失的键。

## 默认值

schema 里每一项可以是合并策略，也可以是一个字面量默认值。写字面量时该通道仍是 last-value 语义，只是在
被写入之前从那个值开始：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": 0, "log": "append"})
graph.add_node("bump", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(app.invoke({}))                 # {'count': 1, 'log': []}
print(app.invoke({"count": 41}))      # {'count': 42, 'log': []}
```

输入里的值会覆盖声明的默认值。Reducer 通道有自己的起始值（`append` 与 `messages` 是 `[]`，`add` 是 `0`），
节点在第一个 super-step 就能读到。

## 下一步

- [组合顺序、分支与循环](control-flow.md) — 顺序、分支、循环与递归上限
- [使用 Send 与 Command](send-command.md) — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
