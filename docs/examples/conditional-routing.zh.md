# 条件路由

<p class="subtitle">把运行送进循环的路由器。</p>

条件边是一个从当前状态到目的地的函数。目的地可以是一个节点、多个节点、一组 `Send` 任务，或者什么都
没有，而且这个决定在运行时做出，而不是在构建时写好。它是把固定流水线变成循环或分支的唯一机制，也因此
是最值得先掌握的一种边。

## 问题

一个支持程序有两类问题、两个作答节点，并且必须仅凭问题本身在两者之间选择。同一个程序还会在节点内部
结束运行，而不是由边来结束 —— 这是同一个决定的第二种形态：下一步由谁选，边还是节点。

<figure class="dg">
--8<-- "snippets/diagrams/ex-router-loop.zh.svg"
<figcaption><strong>图 1。</strong><code>classify</code> 写入路由值，路由器读取它并挑选
<code>fast</code> 或 <code>slow</code>，两者都通向 <code>polish</code>，而 <code>polish</code>
自己用 <code>goto(END)</code> 结束运行。</figcaption>
</figure>

路由器在它之后那个 step 的写入全部合并完之后运行，所以它读到的是上一个节点产生的状态 —— `classify`
写入 `route`，路由器读取它。路由器不是节点：它从不会被调度，不能写通道，也不会出现在更新流里。它唯一
的输出是下一个任务从哪里开始。

## 程序

```python
import langgraph_rs as lg

graph = lg.StateGraph({"question": "last_value", "answer": "last_value", "route": "last_value"})
graph.add_node("classify", lambda state: {"route": "fast" if len(state["question"]) < 20 else "slow"})
graph.add_node("fast", lambda state: {"answer": "quick answer"})
graph.add_node("slow", lambda state: {"answer": "researched answer"})
graph.add_node(
    "polish",
    lambda state: lg.Command(update={"answer": state["answer"].upper()}, goto=lg.END),
)
graph.add_edge(lg.START, "classify")
graph.add_conditional_edges("classify", lambda state: state["route"], {"fast": "fast", "slow": "slow"})
graph.add_edge("fast", "polish")
graph.add_edge("slow", "polish")

print(graph.compile().invoke({"question": "What is a superstep?", "answer": "", "route": ""}))
```

```text
{'answer': 'RESEARCHED ANSWER', 'question': 'What is a superstep?', 'route': 'slow'}
```

问题有 21 个字符，所以 `classify` 写入 `slow`，路由器返回 `slow`，由 `slow` 作答。`path_map` 参数
`{"fast": "fast", "slow": "slow"}` 把路由器的符号键映射到节点名：提供了映射表时，缺失的键是错误，
而不是被当作节点名去查找。随后 `polish` 返回 `Command(update=..., goto=lg.END)`，用一个对象同时应用
更新并路由到 `END` —— 这就是同一个决定的节点内写法。

## 用同一条边实现循环

循环就是指向自己来源节点的条件边。真正结束一个永不满足自身条件的循环的，是递归上限。

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("spin", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "spin")
graph.add_conditional_edges("spin", lambda state: "spin")     # 永不离开

try:
    graph.compile().invoke({"n": 0}, {"recursion_limit": 5})
except GraphRecursionError:
    print("stopped by the recursion limit")
```

```text
stopped by the recursion limit
```

把路由器改成 `"spin" if state["n"] < 3 else lg.END`，同一张图就会以 `{'n': 3}` 结束，因为 `END`
是路由器可以直接返回的目的地。默认预算是 10007 个 super-step；`invoke` 的第二个参数与
`compile(recursion_limit=...)` 分别覆盖单次运行和整张图的预算。

## 同一张图的 Rust 写法

原生路由器返回 `Route`，而 `Command(goto=...)` 在节点侧的等价物是 `NodeOutput::goto(END)`，它与同一个
对象里写入的更新一起生效。

```rust
// examples/routing/native_demo.rs —— 同样的路由决定在原生 API 上的写法。
use langgraph_rs::{
    END, NodeOutput, Route, RunConfig, START, State, StateGraph, StateSchema, reducers,
};

impl State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("question")
            .last_value("answer")
            .last_value("route")
            .with_reducer("trace", reducers::append())
    }
}

fn build() -> langgraph_rs::CompiledGraph<DemoState> {
    StateGraph::<DemoState>::new()
        .add_node("classify", |state: &DemoState| {
            let route = if state.question.len() < 20 {
                "fast"
            } else {
                "slow"
            };
            Ok(NodeOutput::new()
                .set("route", route)
                .set("trace", json!(["classify"])))
        })
        .add_node("polish", |state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", state.answer.to_uppercase())
                .set("trace", json!(["polish"]))
                .goto(END))
        })
        .add_edge(START, "classify")
        .add_conditional_edges("classify", |state: &DemoState| {
            Ok(Route::node(state.route.clone()))
        })
        .add_edge("fast", "polish")
        .add_edge("slow", "polish")
        .set_finish_point("polish")
        .compile()
        .expect("graph compiles")
}
```

`Route::node` 与 `Route::end` 是最常用的两个构造函数；`Route::nodes` 在一个 step 里路由到多个节点，
`Route::sends` 用于扇出。Python 绑定在同样的情况下返回节点名或一组 `Send` 对象。

## 为什么能工作

| 路由器返回值 | 会发生什么 |
|---|---|
| 节点名（`"fast"`） | 该节点被排进下一个 super-step |
| `END`（或空列表） | 不再调度任何任务，运行结束 |
| 节点名列表 | 列表里每个节点都在下一个 super-step 被调度 |
| 一组 `Send` 对象 | 每个 `Send` 一个任务，各带自己的输入 |
| `None` | `ValueError: Branch did not return a valid destination` |

1. `classify` 在第一个 super-step 运行并写入 `route`。
2. 写入合并之后，`classify` 的路由器带着合并后的状态被调用，返回 `slow`。
3. `slow` 被排进下一个 super-step；`fast` 不会运行。
4. `polish` 返回一个同时携带更新和 `goto` 的 `Command`，于是更新被合并、运行同时被路由到 `END`。

有两类失败值得区分。名字存在但不在 `path_map` 里时抛
`RuntimeError: invalid route from 'c': router returned 'x' which is not present in the path map`。
名字根本不是节点、又没有提供映射表时不会抛错：引擎在 stderr 打一条警告
（`node 'c' routed to unknown node 'nope'; ignoring it`）并丢掉这条路由，运行随之结束 —— 这一点
很容易被误当成「图正常跑完了」。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 路由器返回 `None` | `ValueError: Branch did not return a valid destination` | 返回节点名、`END` 或空列表 |
| 路由器返回拼错的节点名 | 路由被丢弃并打警告，运行静默结束 | 检查名字，或传入 `path_map` 让错误显性化 |
| 路由键不在 `path_map` 里 | `RuntimeError: invalid route from …` 并点名该键 | 补上键，或去掉映射表 |
| 循环没有可达的出口 | 走满 10007 个 super-step 后抛 `GraphRecursionError` | 让条件可达，或设更小的上限 |
| 路由所依赖的通道正是该节点自己写的 | 可以工作：路由器看到合并后的写入 | 无需处理，但要让写入与读取都显眼 |
| 路由器带副作用 | 路由器每次访问都会运行，且只产生目的地 | 让路由器保持纯函数 |

## 下一步

- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
- [记忆与 store](memory-store.md) — 活得比线程更久的事实
