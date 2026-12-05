# 通道与 reducer

<p class="subtitle">写入如何合并：最新值、自定义 reducer、默认值。</p>

通道是状态里的一个具名槽位，外加一条「写入到达时怎么办」的规则。这条规则就是 reducer，也正是并行写入
安全的原因：同一个 super-step 里两个节点可以都写同一个通道，而 reducer 决定结果是拼接、求和、保留最新，
还是干脆拒绝合并。

## 问题

两个节点在同一个 super-step 运行，并且都写 `items` 与 `total`。没有合并规则时，引擎对一个通道会拿到两个
答案，运行无法继续，所以每个通道都要先有策略，图才跑得起来。下面的程序给两个通道不同的策略，并在第三个
节点里读取合并结果。

<figure class="dg">
--8<-- "snippets/diagrams/ex-reducer-merge.zh.svg"
<figcaption><strong>图 1。</strong><code>left</code> 与 <code>right</code> 在同一个 super-step
运行；<code>items</code> 以拼接合并，<code>total</code> 取较大值，<code>note</code> 只有一个写入者，
默认的最新值规则就够了。</figcaption>
</figure>

合并按通道逐个进行，发生在该 step 的所有任务都返回之后。`left` 与 `right` 互相看不到对方的写入：
每个节点拿到的都是 step 开始时的状态，两条答案由 reducer 在事后调和。这也是为什么拼接顺序属于合并的
性质，而不是节点代码的性质。

## 程序

```python
import langgraph_rs as lg


def append(left, right):
    return (left or []) + (right or [])


def merge_max(left, right):
    return max(left or 0, right or 0)


graph = lg.StateGraph({"items": append, "total": merge_max, "note": "last_value"})
graph.add_node("left", lambda state: {"items": ["left-1", "left-2"], "total": 3})
graph.add_node("right", lambda state: {"items": ["right-1", "right-2"], "total": 7})
graph.add_node(
    "summarize",
    lambda state: {"note": f"{len(state['items'])} items, total={state['total']}"},
)
graph.add_edge(lg.START, "left")
graph.add_edge(lg.START, "right")
graph.add_edge("left", "summarize")
graph.add_edge("right", "summarize")
graph.add_edge("summarize", lg.END)

state = graph.compile().invoke({"items": [], "total": 0, "note": ""})
print(sorted(state["items"]), state["total"], state["note"])
```

```text
['left-1', 'left-2', 'right-1', 'right-2'] 7 4 items, total=7
```

`items` 保留两次写入，因为 `append` 返回它们的拼接。`total` 留下 `7`，因为 `merge_max` 取较大值。
`note` 只由 `summarize` 写入，所以默认的 `last_value` 策略从来不需要做选择。两条从 `START` 出发的边
同时把 `summarize` 变成汇合点：它在下一个 super-step 只运行一次，此时两个父节点都已写入。

## 没有 reducer 会怎样

未标注通道的默认策略是 `last_value`，每个 super-step 只接受一次写入。同一 step 的第二次写入是错误，
而不是悄悄丢失。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"value": 0})
except Exception as error:
    print(type(error).__name__)
```

```text
InvalidUpdateError
```

错误信息会点名通道并要求 reducer：`At key 'value': Can receive only one value per step. Use an
Annotated key to handle multiple values.` 下表列出这个错误的常见来源与处理方式。

## 同一张图的 Rust 写法

原生 schema 声明同样的三个通道；自定义 reducer 是作用于两个 JSON 值的闭包，`reducers::append()` 则是
Python `append` 函数的预制等价物。

```rust
// examples/state_reducers/native_demo.rs —— 同一批通道在原生 API 上的写法。
use langgraph_rs::{
    NodeOutput, Reducer, RunConfig, START, State, StateGraph, StateSchema, reducers,
};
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

`Reducer::new` 以 `&Value` 接收已存的值与新的写入，所以闭包在比较前要先解包。Python 绑定用的是同样的
两个参数，只是以普通对象传入，因此 reducer 在两个 API 之间移植时只需改签名，不需要重新设计。

## 为什么能工作

| 通道类型 | 合并方式 | 默认值 |
|---|---|---|
| `last_value` | 保留最新写入；同一 step 两次写入是错误 | `None` |
| `append` | 拼接数组 | `[]` |
| 自定义可调用对象 | 返回函数的结果 | 无 |
| `add_messages` | 按消息 id 合并，并处理 `RemoveMessage` | 首次写入时为 `[]` |

1. `invoke` 用输入给通道播种；输入省略的通道在节点第一次写入时从 reducer 的默认值开始，这也是
   `append` 通道从 `[]` 开始的原因。
2. `left` 与 `right` 在第一个 super-step 用播种后的状态运行。
3. 每个返回的映射按通道逐个应用：`items` 走 `append`，`total` 走 `merge_max`，没有节点写 `note`。
4. `summarize` 因为有两条入边而在第二个 super-step 运行，因此它看到的是两次写入合并后的值 ——
   4 个元素、总和 7。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 一个 `last_value` 通道有两个写入者 | 运行时的 `InvalidUpdateError` | 为该通道声明 reducer |
| 依赖两次并行写入的合并顺序 | 落地顺序属于实现细节 | 跨引擎比较前先排序 |
| reducer 改变了通道类型 | 下一个节点读到的形状与 schema 承诺的不一致 | 让 reducer 的返回类型保持稳定 |
| 在 reducer 里读别的通道 | reducer 只看得到一个已存值与一次写入 | 只合并这两个参数 |
| 把 `{"k": "append"}` 当作 LangGraph API | 映射字面量是本扩展的语法 | 需要可移植时用 `TypedDict` 加 `Annotated[int, operator.add]` |

## 下一步

- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
