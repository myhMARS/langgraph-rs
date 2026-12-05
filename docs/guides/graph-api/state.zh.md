# 定义与更新状态

<p class="subtitle">声明通道、reducer、消息与 schema 分层。</p>

状态是一次运行的共享记忆：一组具名**通道**，每条通道自带合并规则。节点从不修改状态，它返回写入，
引擎把每条写入折叠进对应通道。本页讲通道策略、reducer 集合、消息处理、屏障，以及决定状态如何进出图
的 schema 分层。

## 通道是状态的单位

通道是状态里的一个具名槽位，外加决定写入如何落入其中的规则；所有策略都在回答同样两个问题：同一
super-step 内多条写入到达时怎么办，以及下一个 super-step 节点读回什么。

<figure class="dg">
--8<-- "snippets/diagrams/state-write-merge.zh.svg"
<figcaption><strong>图 1。</strong>节点返回"通道到值"的映射；引擎按通道拆分，每条通道对本步的写入批次应用自己的规则，合并后的值成为下一个 super-step 的状态。</figcaption>
</figure>

从左往右读：节点在一次返回值里写了四条通道，引擎不允许节点碰存储中的状态，拆分按通道名进行。每条
通道收到的是本步内发给它的整批写入，这正是 `last_value` 能拒绝两个写者、而 `append` 能接受任意多个
写者的原因。合并后的映射在本步所有任务返回之后统一发布，因此没有任务会看到写了一半的状态。

三种策略的区别只在那两个答案上：

| 策略 | 写入规则（单个 super-step） | 读回 |
|---|---|---|
| `last_value` | 只能有一次写入，第二次即报错 | 最新的值 |
| `any_value` | 任意多次写入，最后一次生效 | 最新的值 |
| `ephemeral_value` | 默认只允许一次写入（`guard=True`） | 该值，仅一步可见 |
| `untracked_value` | 默认只允许一次写入（`guard=True`） | 该值，不写入检查点 |
| `topic` | 展平数组写入，只保留当前步 | 本步的值，或不存在 |
| `topic_accumulate` | 展平数组写入并累积 | 至今写过的全部值 |
| `append` | 拼接数组写入 | 累积列表，起始为 `[]` |
| `add` | 数值求和 | 累积和 |
| `messages` | 按 `id` 合并，识别删除标记 | 消息列表 |
| `delta` | 用整批写入调用一次 reducer | 折叠后的值 |
| `last_value_after_finish` | 与 `last_value` 相同 | 图结束后才可见 |
| `named_barrier` | 收集写者名直到全部到齐 | Rust 是 `true` 或已到的名字；Python 打开后为 `None` |

## 通道策略

上面每种策略在两种语言里的写法一致：Python 的 schema 映射里是一个字符串，Rust 里是 `StateSchema`
上的构建器方法。Rust 枚举使用同一套名字，因此下表就是两边共享的词汇表。

| Python schema 取值 | Rust 声明 | 底层通道 |
|---|---|---|
| `"last_value"` | `.last_value("x")` | `Channel::LastValue` |
| `"any_value"` | `.any_value("x")` | `Channel::AnyValue` |
| `"ephemeral_value"` | `.ephemeral_value("x")` | `Channel::EphemeralValue { guard }` |
| `"untracked_value"` | `.untracked_value("x")` | `Channel::UntrackedValue { guard }` |
| `"topic"` | `.topic("x")` | `Channel::Topic { accumulate: false }` |
| `"topic_accumulate"` | `.topic_accumulate("x")` | `Channel::Topic { accumulate: true }` |
| `"append"` | `.with_reducer("x", reducers::append())` | `Channel::Reducer` |
| `"add"` | `.with_reducer("x", reducers::add())` | `Channel::Reducer` |
| `"messages"` | `.with_reducer("x", reducers::messages())` | `Channel::Reducer` |
| `"delta"` | `.delta("x", reducers::append_batch())` | `Channel::Delta` |
| `"last_value_after_finish"` | `.last_value_after_finish("x")` | `Channel::LastValueAfterFinish` |
| 通道对象 | `.named_barrier("x", ["a", "b"])` | `Channel::NamedBarrierValue { names }` |

有两点值得提前说明。第一，没有 `overwrite` 这种通道策略：绕过 reducer 是写入的属性而不是通道的属性，
Rust 侧写作 `NodeOutput::replace`。第二，屏障在 Rust 里是通道、在 Python 里是对象，因为屏障需要一组
写者名字，而不是固定的合并函数。

```python
import langgraph_rs as lg

graph = lg.StateGraph({
    "value": "last_value",   # 每个 super-step 一个写者
    "items": "append",       # 列表，跨步累积
    "total": "add",          # 数值，求和
    "messages": "messages",  # 聊天历史，按 id 合并
})
graph.add_node("bump", lambda state: {
    "value": state["value"] + 1,
    "items": ["bump"],
    "total": 10,
})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

print(graph.compile().invoke({"value": 0, "items": [], "total": 0, "messages": []}))
```

同一份 schema 用 `TypedDict` 写出，也就是 LangGraph 程序常见的形态：

```python
import operator
from typing import Annotated, TypedDict

import langgraph_rs as lg


class State(TypedDict, total=False):
    value: int                            # 默认为 last_value
    items: Annotated[list, operator.add]  # 任意可调用对象都能做 reducer
    total: Annotated[int, operator.add]


graph = lg.StateGraph(State)
graph.add_node("bump", lambda state: {"total": 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
print(graph.compile().invoke({"items": [], "total": 41}))
```

带可调用 reducer 的 `Annotated` 通道从该类型的空值开始，所以 `total` 在没人写入之前就是 `0`，
`items` 是 `[]`。既没有注解也没有字面默认值的 `last_value` 通道根本没有起始值：它只在有人写入之后
才出现在状态里，更早读取它的节点需要在 schema 里给出默认值。

## 哪种任务用哪种通道策略

选择由两个问题决定：同一个 super-step 内有多少写者访问该通道，以及这个值是否需要跨步保留。

| 任务 | 策略 | 选择条件 |
|---|---|---|
| 每步由单个节点覆盖的结果 | `last_value` | 写入已被边串行化 |
| 多个并行分支都可能设置的标志 | `any_value` | 任一分支持有即可，值不累积 |
| 记录、日志、结果列表 | `append` | 每次写入都增加一个元素 |
| 计数器或累计和 | `add` | 写入是数值 |
| 聊天历史 | `messages` | 元素是带 id 的消息，且删除有意义 |
| 只给下一个节点读取的临时值 | `ephemeral_value` | 值不能泄漏到下一步之后 |
| 不应进入检查点的大对象 | `untracked_value` | 值在每次运行中重建 |
| 每步折叠一次而非每次写入折叠一次 | `delta` | reducer 需要整批数据 |
| 只在结束时发布的值 | `last_value_after_finish` | 中途读取会造成误解 |
| 等待具名写者的汇合 | `named_barrier` | 多个分支都结束后才运行某个节点 |

`topic` 是 LangGraph 对"只在一个 super-step 内可见"的通道的默认选择；如果希望保留值，通常要的是
`append`。

## reducer：内置、可调用与 DeltaChannel

reducer 是二元函数：当前值、传入写入、合并后的值。内置集合覆盖常见形态，任何符合该形态的函数都可以
当 reducer。

| reducer | 行为 | 起始值 |
|---|---|---|
| `reducers::append()` / `"append"` | 拼接数组 | `[]` |
| `reducers::append_batch()` | 展平一步内的写入列表 | `[]` |
| `reducers::add()` / `"add"` | 数值相加，能整除时给整数 | 由第一次写入推导 |
| `reducers::messages()` / `"messages"` | 按 `id` 合并消息 | `[]` |

`append_batch` 的存在是因为两类通道调用 reducer 的方式不同。`Reducer` 通道逐条折叠本步的写入，
所以 `append` 先看到 `["x"]` 再看到 `["y"]`；`delta` 通道**每个 super-step 只调用一次** reducer 并
传入写入列表，因此 reducer 必须自行展平该列表。

```python
import langgraph_rs as lg


def keep_max(current, incoming):
    return max(current, incoming)


graph = lg.StateGraph({"total": keep_max})
graph.add_node("fast", lambda state: {"total": 3})
graph.add_node("careful", lambda state: {"total": 7})
graph.add_edge(lg.START, "fast")
graph.add_edge(lg.START, "careful")
graph.add_edge("fast", lg.END)
graph.add_edge("careful", lg.END)

print(graph.compile().invoke({"total": 0}))      # {'total': 7}
```

`DeltaChannel` 用接收批次的 reducer 折叠累积值：

```python
import operator

import langgraph_rs as lg
from langgraph_rs.channels import DeltaChannel


def extend(current, batch):
    """每个 super-step 调用一次；`batch` 是该步的全部写入。"""
    for write in batch:
        current = current + write
    return current


graph = lg.StateGraph({"items": DeltaChannel(extend, list)})
graph.add_node("one", lambda state: {"items": [1]})
graph.add_node("two", lambda state: {"items": [2]})
graph.add_edge(lg.START, "one")
graph.add_edge("one", "two")
graph.add_edge("two", lg.END)

print(graph.compile().invoke({}))                # {'items': [1, 2]}
print(graph.compile().invoke({"items": [0]}))    # {'items': [0, 1, 2]}
```

给 delta 通道直接传 `operator.add` 是错的：它把批次当成一个元素拼接，得到嵌套列表 `[[1], [2]]`
而不是展平结果。Rust 里的 `append_batch` 正是为这种形状准备的。

## 消息与 `add_messages`

`messages` 就是 `add_messages`：写入被追加，同 id 的消息就地替换已有条目，删除标记按 id 删除。

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import RemoveMessage, add_messages

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("reply", lambda state: {"messages": [AIMessage(content="hi", id="m2")]})
graph.add_edge(lg.START, "reply")
graph.add_edge("reply", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello")]})
print([message.type for message in out["messages"]])      # ['human', 'ai']
```

删除与替换走同一条通道。节点返回 `RemoveMessage` 删除某个 id，返回带已有 id 的消息则覆盖该条目：

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import REMOVE_ALL_MESSAGES, RemoveMessage

graph = lg.StateGraph({"messages": "messages"})
graph.add_node("fix", lambda state: {
    "messages": [
        RemoveMessage(id=state["messages"][0].id),   # 删除第一条消息
        AIMessage(content="replacement", id="m2"),   # 按 id 替换或追加
    ]
})
graph.add_edge(lg.START, "fix")
graph.add_edge("fix", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello"), ("ai", "hi")]})
print([(message.type, message.content) for message in out["messages"]])
```

`RemoveMessage(id=REMOVE_ALL_MESSAGES)` 清空整个列表。Rust 侧同样的标记是 `RemoveMessage::new(id)`
配合 `to_value()`，通道写成 `.with_reducer("messages", reducers::messages())`。

删除一个不存在的 id 在两边都是错误而不是空操作：reducer 拒绝删除找不到的东西。

## 屏障与汇合

屏障通道要等每个具名写者都写过一次才打开。它是扇入汇合的底层原语，构建器可以自动装一个。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b1", lambda state: {"seen": ["b1"]})
graph.add_node("b2", lambda state: {"seen": ["b2"]})
graph.add_node("j", lambda state: {"seen": ["j"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b1")
graph.add_edge("b1", "b2")
graph.add_edge(["a", "b2"], "j")        # 屏障：j 等两个来源
graph.add_edge("j", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b1', 'b2', 'j']}
```

让汇合等待的正是 `add_edge` 的列表形式。分开写 `add_edge("a", "j")` 和 `add_edge("b2", "j")` 不会
等待：只要有父节点在某个 super-step 触发，`j` 就在那一步运行一次，因此长度不等分支会让汇合节点运行
两次。屏障正是"某个父节点就绪就跑"与"所有父节点都完成才跑"的分界。

屏障通道名为 `join:<sources>:<target>`，来源之间用 `+` 连接，这个名字就是 `stream_mode="tasks"`
里报告的任务触发名：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("j", lambda state: {"seen": ["j"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], "j")
graph.add_edge("j", lg.END)

app = graph.compile()
for chunk in app.stream({"seen": []}, stream_mode="tasks"):
    if "triggers" in chunk:
        print(chunk["name"], chunk["triggers"])
```

手工搭建的屏障在 Python 里是通道对象，在 Rust 里是 schema 方法。它提供的是时序：每个具名写者都写过
之后通道打开，而它暴露的值是 `None`，因此节点是通过"自己运行了"这件事得知屏障已放行，而不是通过通道
里的值。

```python
import langgraph_rs as lg
from langgraph_rs.channels import NamedBarrierValue

graph = lg.StateGraph({
    "joined": NamedBarrierValue(str, {"a", "b"}),
    "order": "append",
})
graph.add_node("a", lambda state: {"joined": "a", "order": ["a"]})
graph.add_node("b", lambda state: {"joined": "b", "order": ["b"]})
graph.add_node("join", lambda state: {"order": ["join"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")
graph.add_edge("b", "join")
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"order": []}))
# {'joined': None, 'order': ['a', 'b', 'join']}
```

结束期变体 `NamedBarrierValueAfterFinish` 使用同一套 seen 集合，但只在图结束时才打开，因此它是终态
检查点里的标记，而不是给节点用的闸门。

## 输入层、内部状态与输出层

一张图可以为同一批通道声明三种视图：调用方能提交什么、运行内部保留什么、运行返回什么。

<figure class="dg">
--8<-- "snippets/diagrams/state-schema-layers.zh.svg"
<figcaption><strong>图 2。</strong>输入层过滤调用方可提交的键，内部状态保留全部已声明通道与私有通道，输出层决定运行返回什么。</figcaption>
</figure>

三层是同一份合并状态上的过滤器，作用在不同边界上。输入过滤在第一个 super-step 之前执行一次，输出
过滤在最后一个 super-step 之后执行一次。私有通道在两边都被排除，因此它在图内可写可读，在图外不可见。

| 层 | Python | Rust | 决定什么 |
|---|---|---|---|
| 输入 | `input_schema=["a"]` | `.with_input_channels(["a"])` | 调用方可以提交的键 |
| 输出 | `output_schema=["b"]` | `.with_output_channels(["b"])` | `invoke` 返回的键 |
| 私有 | `private_schema=["b"]` | `.with_private_channels(["b"])` | 永不返回、也不持久化的键 |

```python
import langgraph_rs as lg

graph = lg.StateGraph({}, input_schema=["a"], output_schema=["b"])
graph.add_node("inc", lambda state: {"b": state["a"] + 1})
graph.set_entry_point("inc")
graph.set_finish_point("inc")

print(graph.compile().invoke({"a": 1, "c": 9}))   # {'b': 2}
```

`c` 在入口被丢弃，节点自己的写入保留在内部，只有 `b` 到达调用方。

私有通道适合放节点为下一步自行计算的值，例如计划或草稿缓冲：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"question": "last_value", "plan": "last_value"}, private_schema=["plan"])
graph.add_node("plan", lambda state: {"plan": ["lookup", "answer"]})
graph.add_node("answer", lambda state: {"question": state["question"] + " -> answered"})
graph.add_edge(lg.START, "plan")
graph.add_edge("plan", "answer")
graph.add_edge("answer", lg.END)

app = graph.compile()
print(app.invoke({"question": "why"}))            # {'question': 'why -> answered'}
```

## 默认值

schema 里的一项要么是合并策略，要么是字面量默认值。写字面量时该通道仍是 last-value 语义，并在被写入
之前持有那个起始值。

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

提交的值会覆盖声明的默认值，而 reducer 通道从自己的空值开始：`append` 与 `messages` 是 `[]`，
`Annotated[int, operator.add]` 是 `0`。在 Rust 里，类型化状态的 `Default` 实现扮演同样的角色
（用于检查点未携带的通道），`StateSchema::default_values()` 列出 schema 自己声明的默认值。

### reducer 通道的初值从哪里来

reducer 需要一个可以折叠的起点，给出它的方式有三种 —— 区别在于第一次写入之前通道是否存在。

**由注解的类型播种。** `TypedDict` 里 `Annotated[list, reducer]` 从 `[]` 开始，
`Annotated[int, reducer]` 从 `0` 开始，`Annotated[dict, reducer]` 从 `{}` 开始：通道由注解的类型构造，
这正是 LangGraph 的 `BinaryOperatorAggregate` 的做法。没有 JSON 形态的通道（`Annotated[set, …]`）
不会得到初值，因为引擎的状态就是 JSON。

```python
import operator
from typing import Annotated, TypedDict

import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


class State(TypedDict, total=False):
    items: Annotated[list, operator.add]   # 从 [] 开始
    total: Annotated[int, merge_max]       # 从 0 开始
    note: str                              # last-value，初始不存在


graph = lg.StateGraph(State)
graph.add_node("noop", lambda state: {})
graph.add_edge(lg.START, "noop")
graph.add_edge("noop", lg.END)

print(graph.compile().invoke({}))           # {'items': [], 'total': 0}
```

只有这六种注解类型带初值，且初值恒为该类型的零值：

| 注解 | 播种值 |
|---|---|
| `Annotated[int, reducer]` | `0` |
| `Annotated[float, reducer]` | `0.0` |
| `Annotated[bool, reducer]` | `False` |
| `Annotated[str, reducer]` | `""` |
| `Annotated[list, reducer]` | `[]` |
| `Annotated[dict, reducer]` | `{}` |

其余类型根本没有初值：`Annotated[Optional[int], …]`、`Annotated[tuple, …]`、`Annotated[frozenset, …]`
以及任何类类型 —— 在有人写入之前，通道在快照里是不存在的。dataclass 或 Pydantic 的**字段默认值也不参与**：
`total: Annotated[int, merge_max] = 5` 依然从 `0` 开始。这条规则与 LangGraph 一致 —— 它的
`BinaryOperatorAggregate` 由类型初始化，而不是由字段初始化。

**由输入播种。** 提交的值会先经过 reducer，因此传 `{"total": 10}` 就是让这次运行从调用方选定的数字
开始，而不是类型上的零。

**由 schema 播种任意 JSON 值。** 内部通道形式 `{"__reducer__": fn, "__default__": value}` 就是上面
`Annotated` 展开后的样子，构建器直接接受它，这也是 Python 侧唯一能给非零初值的写法：

```python
import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


graph = lg.StateGraph({
    "total": {"__reducer__": merge_max, "__default__": 100},
    "items": {"__reducer__": lambda left, right: left + right, "__default__": ["seed"]},
})
graph.add_node("noop", lambda state: {})
graph.add_edge(lg.START, "noop")
graph.add_edge("noop", lg.END)

print(graph.compile().invoke({}))       # {'items': ['seed'], 'total': 100}
```

Rust 侧同一件事是 reducer 上的构建器调用：把 `reducers::append().with_default(json!(["seed"]))`
传给 `StateSchema::with_reducer`。

**映射 schema 里的可调用 reducer 没有初值**：`{"total": merge_max}` 在节点写入之前不会出现 `total`，
读取它的节点必须自己兜底 —— 而 `{"total": 0}` 这样的字面量是带默认值的 *last-value* 通道，不是 reducer。
两种行为放在一起：

```python
import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


graph = lg.StateGraph({"total": merge_max, "items": "append"})
graph.add_node("bump", lambda state: {"total": state.get("total", 0) + 1, "items": ["x"]})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(app.invoke({}))                       # {'items': ['x'], 'total': 1}
print(app.invoke({"total": 10}))            # {'items': ['x'], 'total': 11}
```

## 同样的规则在 Rust 里

Rust 的状态是结构体，schema 是 trait 方法，节点返回 `Result<NodeOutput>`。reducer 是同样的函数，
通过 `reducers::` 取得：

```rust
// examples/state_reducers/native_demo.rs — schema 与它的通道。
use langgraph_rs::{NodeOutput, Reducer, State, StateGraph, StateSchema, reducers};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DemoState {
    items: Vec<String>,
    total: i64,
    note: String,
}

impl State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .with_reducer("items", reducers::append())
            .with_reducer(
                "total",
                Reducer::new(|current: &Value, incoming: &Value| {
                    let left = current.as_i64().unwrap_or(0);
                    let right = incoming.as_i64().unwrap_or(0);
                    Ok(json!(left.max(right)))
                }),
            )
            .last_value("note")
    }
}
```

这段 schema 来自可编译示例 `examples/state_reducers/native_demo.rs`：其中 `left` 与 `right` 在同一个
super-step 运行并都写 `items` 与 `total`，合并结果是追加的两组元素与较大的 total。由此有三条 Rust
特有的规则：

- `StateSchema::new()` 是严格的：写未声明的通道会报错，而不是被静默丢弃。
- `StateSchema::dynamic()` 接受任意通道并按 `last_value` 处理，`JsonState` 用的就是它。
- 状态值必须能序列化成 JSON 对象，因此 newtype 或枚举不能作为图状态。

## 常见陷阱

| 陷阱 | 后果 | 处理 |
|---|---|---|
| 同一 super-step 内两个写者写 `last_value` | Python 抛 `InvalidUpdateError`，Rust 得到 `Error::ConcurrentUpdate` | 声明 reducer，或用边把写者串行化 |
| 写未声明的通道 | Python schema 静默丢弃；`StateSchema::new()` 报 `UnknownChannel` | 声明该通道，或者有意使用 `dynamic()` |
| 删除不存在的消息 id | `messages` reducer 让这一步失败 | 先确认 id，或把消息保留在状态里 |
| 在下一步读取非累积的 `topic` | 值已消失 | 改用 `topic_accumulate` 或 `append` |
| 给 delta 通道写单条写入式的 reducer | 它收到批次，结果出现嵌套列表 | 展平批次（Rust 用 `append_batch`） |
| 期望提交的输入替换整个通道 | 输入被当作一次写入折叠进 reducer | 从 reducer 期望的空值开始 |
| 试图从 Python 绕过 reducer | 绑定没有实现 overwrite 写入 | 换一条能接受该值的 reducer 通道 |

## 下一步

- [组合顺序、分支与循环](control-flow.md) — 顺序、分支、循环与递归上限
- [使用 Send 与 Command](send-command.md) — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
