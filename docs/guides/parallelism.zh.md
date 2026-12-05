# 并行

<p class="subtitle">superstep、扇出、汇合与它们背后的顺序保证。</p>

Pregel 的 super-step 是并发的单位。在一步开始时已就绪的任务都会在该步结束前执行；写入按任务顺序合并一次，
只有到了那时路由才会选择下一步。这一条规则同时解释了引擎的并行性与确定性。

因此并行是声明出来的，而不是临场发挥的：一个节点伸出的两条边就是同一步里的两个任务，而汇合是一个等待它点名
的那些来源的屏障。

## super-step 是并发的单位

一步开始时已就绪的节点都在这一步里执行，它们全部结束之前不会有任何合并。

<figure class="dg">
--8<-- "snippets/diagrams/parallel-superstep.zh.svg"
<figcaption><strong>图 1。</strong>三个任务被调度进同一个 super-step 并发执行，它们的写入按任务顺序合并一次。</figcaption>
</figure>

dispatch 节点发出三个 `Send`，因此这一步里有三个 worker 任务。它们的完成顺序不固定 —— 谁先结束不属于约定
—— 但合并沿任务列表行进，所以每次运行得到的状态相同。这就是引擎给出的交易：并发执行，确定性折叠。

## 用边扇出

从 `START` 出发的两条静态边把两个节点放进同一个 super-step。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b']}
```

两个节点看到同一份输入状态，谁也看不到对方的写入。结果之所以有序，是因为 `append` 按任务顺序折叠，而不是
因为 `a` 比 `b` 先结束。

同样的形状可以从任何节点出发：多条出边意味着下一步的多个任务。条件边返回多个目标时在运行时做同样的事。

## 汇合

`add_edge(["a", "b"], "merge")` 不是两条独立边。构建器创建一个 `join:a+b:merge` 屏障；每个来源写入自己的
名字，只有在两个名字都出现之后 `merge` 才会被调度。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_node("x", lambda state: {"out": ["x"]})
graph.add_node("merge", lambda state: {"out": ["merge"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("b", "x")
graph.add_edge(["a", "x"], "merge")
graph.add_edge("merge", lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b', 'x', 'merge']}
```

两个来源在不同 super-step 到达 —— `a` 在第一步，`x` 在第二步 —— `merge` 仍然只运行一次，在第三步。屏障
记住哪些名字已经写入，因此汇合既不重复计数也不会提前执行。

两条普通边（`a → merge` 与 `x → merge`）是另一种接线：每条边在自己的来源结束时就会触发，因此来源错开时
目标会按边各跑一次。来源落在同一步时引擎仍会对任务去重，这让差异很容易被忽略。目标需要所有来源时，用列表
形式。

## 用 Send 扇出

`Send` 为每个条目创建一个任务，并绕过节点名去重，因此同一个节点可以在一个 super-step 里以不同输入运行多次。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "dispatch")

print(graph.compile().invoke({"items": []}))   # {'items': [0, 1, 2]}
```

每个 worker 把 `Send` 的参数当作自己的输入状态，因此 map 步骤不必先把工作项编码进通道。worker 的数量在运行时
决定，这正是静态边无法表达的情形。

`Send` 的参数是对象时成为该任务的状态覆盖；非对象参数成为标量输入。传 `None` 时节点用当前状态运行，这是
"同一份状态、多条分支"的扇出形态。

## 合并写入

任何路由发生之前，结果按任务顺序折叠。通道决定多次写入的含义，这个决定就是"汇合"与"失败"之间的区别。

<figure class="dg">
--8<-- "snippets/diagrams/parallel-conflict.zh.svg"
<figcaption><strong>图 2。</strong>同一个 <code>last_value</code> 通道在一步内被写两次是引擎会报告的歧义；reducer 把同样的写入变成一次折叠。</figcaption>
</figure>

| 通道 | 并发写入 |
|---|---|
| `last_value` | 以 `InvalidUpdateError` 拒绝；写入值相同也会被拒绝 |
| `any_value` | 最后一次写入胜出 |
| `append` / reducer | 按任务顺序从左到右折叠 |
| `topic` | 所有写入都被追加 |

所以扇出通常通过 reducer 写入。两个节点写同一个 `last_value` 通道是歧义，而不是一种合并策略，引擎会报告它，
而不是悄悄挑一个赢家。

## 合并冲突长什么样

冲突在合并时抛出，此时节点已经运行完毕，而这一步的写入一个都不会提交。

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": 1})
graph.add_node("b", lambda state: {"v": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], lg.END)

try:
    graph.compile().invoke({"v": 0})
except InvalidUpdateError as error:
    print(error)
# At key 'v': Can receive only one value per step. Use an Annotated key to handle multiple values.
```

Rust 引擎以 `Error::ConcurrentUpdate` 报告同一情况，错误里带通道名、竞争节点以及"声明 reducer"的建议。两种
情况下修法都是通道层面的决定，而不是重试。

## 顺序与确定性

`stream_mode="tasks"` 为每个任务报告一条开始记录与一条结束记录。trigger 说明是哪个通道调度了它：

| Trigger | 含义 |
|---|---|
| `branch:to:<node>` | 一条静态或条件边 |
| `join:<sources>:<node>` | 多来源汇合屏障被打开 |
| `__pregel_push` | 一个 `Send` 任务 |

开始事件在任务开始时立即发出；结束事件在 super-step 结束时按任务顺序到达。有多个 worker 时，开始顺序可能
每次运行都不同，而合并后的状态保持不变，这正是确定性流水线需要的保证。

并发上限是另一个旋钮：Rust 的线程池按机器规模设定（钳制在 2 到 16 之间），`max_concurrency` 限制单个
super-step 的 worker 数以及 `batch` 的并发广度。它只改变时序，从不改变合并结果。

## Rust 侧

`Send` 用 `Send::with_arg` 构造，worker 从状态里读自己的参数。下面的例子还嵌入了一张子图，因此一次构建里
同时展示了扇出与边界。

```rust
// 摘自 examples/subgraph/native_demo.rs
.add_node("dispatch", |_state: &JsonState| {
    let mut output = NodeOutput::new();
    for number in NUMBERS {
        output = output.send(Send::with_arg("worker", json!({ "number": number })));
    }
    Ok(output)
})
.add_node("worker", |state: &JsonState| {
    let number: i64 = state.get_as("number").unwrap_or_default();
    Ok(NodeOutput::new().set("results", json!([number * number])))
})
```

`results` 通道在 schema 里声明了 reducer（`StateSchema::dynamic().with_reducer("results",
reducers::append())`），这正是多个 worker 任务能在同一个 super-step 里写它的原因。没有这条声明，同一张
图会以并发更新错误失败。

## 选择扇出形状

| 需求 | 形状 | 什么时候选 |
|---|---|---|
| 一组固定的分支 | 两条或更多边 | 分支在构图时已知 |
| 所有分支之后跑一个节点 | `add_edge([sources], target)` | 每个分支都必须有贡献才能进入下一步 |
| 列表里每个条目一个任务 | `Send` | 分支数量依赖数据 |
| 同一节点配不同输入 | `Send` | 按节点名去重会把任务合并掉 |
| 分支顺序必须确定 | reducer 通道 | 多个分支写同一个通道 |
| 完全不共享写入 | 各自连到 `END` | 分支是副作用，不是状态更新 |

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 加了分支后抛 `InvalidUpdateError` | 两个任务写同一个 `last_value` 通道 | 在该通道上声明 reducer |
| 汇合跑了两次 | 用了两条独立边，且来源落在不同步骤 | 改用 `add_edge([sources], target)` |
| `Send` 的 worker 看到父状态而不是自己的参数 | 参数是 `None` | 传 `Send::with_arg(node, value)` |
| 合并后的顺序看起来随意 | 通道没有 reducer，某次写入碰巧胜出 | 用 `append` 或可交换的 reducer |
| 只有一个 `Send` 任务执行了 | 路由返回单个 `Send`，而不是列表 | 返回 `Send` 的列表 |
| 某条并行分支被静默跳过 | 它的 trigger 从未触发 | 检查边与路由函数的返回值 |
| 扇出比预期慢 | `max_concurrency` 限制了 worker | 调高它，或检查线程池大小 |

## 下一步

- [容错](fault-tolerance.md) — 节点失败时的重试、超时与错误处理
- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
- [应用结构](application-structure.md) — 承载一张图的项目该如何组织
