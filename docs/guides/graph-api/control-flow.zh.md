# 组合顺序、分支与循环

<p class="subtitle">顺序、分支、循环与递归上限。</p>

节点只负责返回写入，边决定下一步跑谁。静态边固定后继，条件边通过一个关于状态的函数路由，递归上限则
限制一次运行能走多少个 super-step。本页讲三种边的形状、扇出与汇合、循环，以及错误路由会产生的确切
错误。

## 边决定下一步跑谁

边声明节点运行之后调度什么，而图只在当前 super-step 的全部写入合并完成之后才评估边。

<figure class="dg">
--8<-- "snippets/diagrams/flow-edge-shapes.zh.svg"
<figcaption><strong>图 1。</strong>三种边的形状：静态边固定一个后继，条件边在运行时从若干后继中选择，扇出则同时调度多个任务，由汇合节点收集它们的写入。</figcaption>
</figure>

第一条泳道是顺序：`a` 运行，然后 `b`，各占一个 super-step。第二条是分支：路由器读取合并后的状态并
指定一个目标，于是 `b` 与 `c` 中只有一个运行。第三条是扇出：多个任务被一起调度、在同一个
super-step 内运行，汇合节点收到它们的合并写入。

## 静态边

静态边直接写出目标，`START` 与 `END` 标记图的两端。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

`START` 与 `END` 是哨兵而不是节点。从 `START` 出发的边是入口；多条这样的边把目标放进第一个
super-step，这就是静态的扇出形式。指向 `END` 的边结束那条分支，当没有任务可调度时运行结束。

Rust 里存在同样的构建器方法。`add_edge(from, to)` 的第二个参数接受任何能转换成 `Targets` 的东西，
因此单个名字、名字数组或 `Targets` 值都可以；`set_entry_point(name)` 是单条入口边，
`set_finish_point(name)` 是单条出口边。

## 条件边

条件边是一个关于状态的纯函数，返回下一个目标。它在节点的写入合并之后运行，因此路由器已经能看到它
正在评判的那次更新。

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

路由器返回三种东西之一：一个节点名、一组节点名（下一个 super-step 的扇出），或 `END`。返回 `END`
直接结束分支，不需要专门的节点。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("fan", lambda state: {"seen": ["fan"]})
graph.add_node("x", lambda state: {"seen": ["x"]})
graph.add_node("y", lambda state: {"seen": ["y"]})
graph.add_conditional_edges(lg.START, lambda state: ["x", "y"])
graph.add_edge("fan", lg.END)
graph.add_edge(["x", "y"], "fan")
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(sorted(graph.compile().invoke({"seen": []})["seen"]))   # ['fan', 'x', 'y']
```

路由器在其源节点运行的每个 super-step 被调用一次，结果不写进状态：每次访问都重新计算，这正是路由器
可以充当循环条件的原因。

## 用 `path_map` 做符号键

返回节点名的路由器把判断与图的布局绑在一起。`path_map` 形式把符号键映射到真实目标，于是路由器可以用
结果词（`"ok"`、`"retry"`）说话，由图层决定这些词的含义。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("check", lambda state: {"value": 1})
graph.add_node("publish", lambda state: {"value": 2})
graph.add_conditional_edges("check", lambda state: "ok", {"ok": "publish"})
graph.add_edge(lg.START, "check")
graph.add_edge("publish", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

当键就是节点名时，也可以直接传一组节点名作为简写。映射比裸名字更严格：映射里没有的键会在运行时抛错，
错误里写出源节点与那个键，而不是路由到一个可能不存在的节点。Rust 里入参是 `PathMap`，构建方法是
`add_conditional_edges_mapped`；`PathMap::from([(key, target); N])`、`From<Vec<(&str, &str)>>` 与
`From<IndexMap<String, Vec<String>>>` 是三种被接受的形状，一个键可以映射到多个目标。

## 从 `START` 路由

边可以从 `START` 出发，于是入口本身取决于输入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "append"})
graph.add_node("review", lambda state: {"kind": ["review"]})
graph.add_node("ship", lambda state: {"kind": ["ship"]})
graph.add_conditional_edges(
    lg.START,
    lambda state: "risky" if len(state["kind"]) == 0 else "safe",
    {"risky": "review", "safe": "ship"},
)
graph.add_edge("review", lg.END)
graph.add_edge("ship", lg.END)

app = graph.compile()
print(app.invoke({"kind": []}))               # {'kind': ['review']}
print(app.invoke({"kind": ["seeded"]}))       # {'kind': ['seeded', 'ship']}
```

`set_conditional_entry_point(router)` 是不带 `path_map` 的同一件事。一张图不能同时拥有静态入口与
条件入口，编译阶段会拒绝这种组合。

入口的其余来源是 `set_entry_point(name)`（即一条从 `START` 出发的边）与 `set_finish_point(name)`
（即一条指向 `END` 的边）。

## 扇出与汇合

从 `START` 出发的两条边把两个节点放进同一个 super-step。再次相交的边构成汇合，汇合节点看到的是所有
父节点的合并状态。

<figure class="dg">
--8<-- "snippets/diagrams/flow-join-barrier.zh.svg"
<figcaption><strong>图 2。</strong>长度不同的两条分支汇到同一个节点：分开写边时，汇合节点在父节点触发的每个 super-step 各运行一次；使用屏障时，它在两条分支都写入之后只运行一次。</figcaption>
</figure>

这张图区分了两种写法相近、运行时行为不同的情况。两条普通 `add_edge` 给汇合节点两个独立触发，因此
每个有父节点触发的 super-step 它都运行一次；分支长度不等时就是两次。列表形式
`add_edge([sources], target)` 会装一条名为 `join:<sources>:<target>` 的屏障通道，目标在所有具名来源
写入之后只运行一次。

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
graph.add_edge(["a", "b2"], "j")
graph.add_edge("j", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b1', 'b2', 'j']}
```

屏障在任务流里可见：`j` 报告的触发名是 `join:a+b2:j`，普通节点报告的是 `branch:to:<name>`。同一张图
若写成两条独立的边，`j` 会运行两次，一次在 `a` 的 super-step，一次在 `b2` 的 super-step。

Rust 里 `add_edges_from(["a", "b2"], "j")` 装的是同一条屏障，`Targets` 则承载单条边的多目标形式。

## 循环

循环就是一条往回指的边，通常藏在路由器后面。引擎并不区分循环和普通边：只要还有任务被触发，运行就继续
调度 super-step，而路由器就是退出条件。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value", "rounds": "add"})
graph.add_node("write", lambda state: {"draft": state["draft"] + " x", "rounds": 1})
graph.add_node("review", lambda state: {})
graph.add_edge(lg.START, "write")
graph.add_edge("write", "review")
graph.add_conditional_edges(
    "review",
    lambda state: "write" if state["rounds"] < 3 else lg.END,
)

print(graph.compile().invoke({"draft": "", "rounds": 0}))
# {'draft': ' x x x', 'rounds': 3}
```

循环体里的每个节点每访问一次花掉一个 super-step，因此一圈的成本是它访问的节点数，而不是整张图的
节点数。`review` 节点刻意返回空映射：如果它把收到的状态原样返回，就会把每条通道都重新写一遍，
`rounds` 会在每次访问时翻倍。

路由器也可以在循环内部通过返回 `END` 停下整张图，节点则可以用 `Command(goto=END)`（Python）或
`NodeOutput::goto(END)`（Rust）停下，这是判断权属于节点而非边时的出口。

## 递归上限

递归上限是一次运行允许执行的 super-step 数量，它是把失控循环变成错误而不是挂起的护栏。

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
    print(str(error).splitlines()[0])
```

默认预算是 **10007** 个 super-step，与 LangGraph 的数字相同，超出的运行抛 `GraphRecursionError`，
其第一行是 `Recursion limit of 10007 reached without hitting a stop condition.`。

| 作用域 | Python | Rust | 优先级 |
|---|---|---|---|
| 单次运行 | `invoke(input, {"recursion_limit": 25})` | `RunConfig::new().with_recursion_limit(25)` | 高于图的默认值 |
| 单张图 | `compile(recursion_limit=25)` | `CompileOptions::new().with_recursion_limit(25)` | 运行未指定时使用 |
| 进程默认 | — | `DEFAULT_RECURSION_LIMIT`，可被 `LANGGRAPH_DEFAULT_RECURSION_LIMIT` 覆盖 | 回落到 10007 |

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

app = graph.compile(recursion_limit=50)
try:
    app.invoke({"n": 0}, {"recursion_limit": 5})     # 单次运行覆盖图的设置
except GraphRecursionError as error:
    print(str(error).splitlines()[0])                # Recursion limit of 5 reached …
```

有两点容易混淆。上限统计的是 super-step，所以十个节点的循环跑五圈要花五十步，而不是五步。Rust 的错误
变体也带着这个数字（`Error::RecursionLimit(limit)`，显示为
`recursion limit of {limit} supersteps exceeded`），`CompiledGraph::recursion_limit()` 报告图的默认值。

!!! note "预算是步数，不是超时"
    递归上限约束的是进度而不是实际耗时。节点每次阻塞一分钟的循环会运行数小时才耗尽预算；处理这种情况
    的工具是每节点超时，见[配置节点](nodes.md)。

Rust 引擎还把剩余预算暴露给节点：`remaining_steps()` 返回 `limit - step - 1`，`is_last_step()`
报告下一个 super-step 是否会超出预算，于是节点可以干净地退出而不是让运行失败。两者都作为私有通道注入，
并且只在 schema 启用时才有。

## 路由非法时

接线错误出现在两个不同时刻：`compile()` 校验图的时候，以及路由器返回了图无法使用的东西的运行时。

| 情况 | 时机 | 结果 |
|---|---|---|
| 路由器返回的键不在 `path_map` 里 | 运行时 | `RuntimeError: invalid route from \`a\`: router returned \`nope\` which is not present in the path map` |
| 路由器返回从未添加过的节点 | 运行时 | stderr 上一条警告，运行带着已有写入结束 |
| 路由器返回 `None` | 运行时 | `ValueError: Branch did not return a valid destination` |
| `path_map` 把某个键映射到 `START` | 编译时 | ``ValueError: conditional edge `a` maps key `go` to `__start__`, which is not a valid destination`` |
| 边指向不存在的节点 | 编译时 | `ValueError: Found edge ending at unknown node \`ghost\`` |
| 没有从 `START` 出发的边 | 编译时 | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| 同时声明静态入口与条件入口 | 编译时 | `ValueError: a graph cannot combine a static entry point with a conditional entry point` |
| 节点使用保留名 | 编译时 | ``ValueError: `__start__` is a reserved node name`` |
| 同名节点注册两次 | `add_node` 时 | ``ValueError: Node `a` already present.`` |

未知节点是唯一不失败的情况：路由目标被丢弃，警告里写出节点名，运行带着已有状态结束。`path_map` 形式
把这种静默结果变成 `RuntimeError`，这也是大型图倾向使用它的原因。

## 同样的边在 Rust 里

Rust 有同样的三种形状：`add_edge` 是静态边，`add_conditional_edges` 是路由器，`Route` 是路由器的
返回值。`NodeOutput::goto` 是节点侧的跳转，等价于 `Command(goto=...)`。可编译的路由示例里完整的
构建器如下：

```rust
// examples/routing/native_demo.rs — 完整的构建器。
use langgraph_rs::{
    END, NodeOutput, Route, RunConfig, START, State, StateGraph, StateSchema, reducers,
};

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
        .add_node("fast", |_state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", "quick answer")
                .set("trace", json!(["fast"])))
        })
        .add_node("slow", |_state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", "researched answer")
                .set("trace", json!(["slow"])))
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

这段摘录里有三个适用于所有 Rust 图的细节：`Route::node(name)` 是路由结果，`NodeOutput::goto(END)`
让节点在没有路由器的情况下结束运行，路由器返回 `Result<Route>`，因此失败的判断是错误而不是 panic。
`Route` 另外提供 `Route::nodes([..])`（扇出）、`Route::end()`（停止）与 `Route::sends([..])`
（动态扇出），后者是[使用 Send 与 Command](send-command.md)的主题。

## 常见陷阱

| 陷阱 | 后果 | 处理 |
|---|---|---|
| 依赖边的书写顺序来串行并行分支 | 两个目标在同一个 super-step 运行 | 加依赖边或汇合屏障 |
| 长度不等的分支用多条普通边汇合 | 节点每个 super-step 运行一次，因此不止一次 | 用 `add_edge([sources], target)` |
| 路由器返回空值（空列表或假值） | 分支提前结束 | 明确返回 `END` |
| 循环没有退出条件 | 10007 个 super-step 之后抛 `GraphRecursionError` | 让路由器检查计数器或状态标志 |
| 节点把收到的状态原样返回 | 每条通道都被重新写入，累积型通道因此翻倍 | 只返回真正变化的通道 |
| 同时声明条件入口与静态入口 | 编译错误 | 只保留一种入口声明 |
| `path_map` 里有路由器永不返回的键 | 该映射项没被用上，真实键在运行时失败 | 把键集合集中在一处 |
| 以为单次运行的预算会保留 | `RunConfig` 只对那次运行有效 | 用 compile 给图设默认预算 |

## 下一步

- [使用 Send 与 Command](send-command.md) — 用 `Command` 带状态更新地跳转，或用 `Send` 扇出
- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
