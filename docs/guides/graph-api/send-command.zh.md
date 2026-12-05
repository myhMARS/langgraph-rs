# 使用 Send 与 Command

<p class="subtitle">用 `Command` 带状态更新地跳转，或用 `Send` 扇出。</p>

条件边决定运行下一步去哪。另有两个对象扩展这个决定：`Command` 让节点在一次返回值里同时写状态并选定
下一个节点，`Send` 则为每个元素启动一个带独立输入的任务。本页讲这两者、它们恢复暂停线程所用的状态，以及
它们与普通路由函数的区别。

## 让运行前进的两种方式

`Command` 是一种返回值，同时携带路由与更新；`Send` 是一种任务描述，携带某个节点的一份输入。

<figure class="dg">
--8<-- "snippets/diagrams/send-fanout-join.zh.svg"
<figcaption><strong>图 1。</strong>分发节点为每个元素发出一个 <code>Send</code>，每个 worker 任务只收到自己那份输入，reducer 通道把它们的写入汇合回共享状态。</figcaption>
</figure>

这张图画的是 `Send` 存在的理由。分发节点在读取状态之前并不知道要启动多少个 worker，所以这种扇出没法画成
边。每个 `Send` 给出节点名与输入，引擎把它们全部排进同一个 super-step，每个 worker 只看到自己那份输入而
不是整个状态。worker 的写入落在同一条通道上，因此这条通道需要 reducer：同一个 super-step 内有多个任务
写它。

## `Command`：一次写入并跳转

`Command` 是节点在"判断权属于自己"时返回的对象：它先应用更新，再路由。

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

更新在跳转之前生效，所以 `b` 读到的是 `a` 刚写的值。`goto` 接受节点名、节点名列表（下一个 super-step
的扇出）或 `END`；列表形式是不声明边就调度两条分支的便捷写法。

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

不带 `goto` 的 `Command` 只携带更新，节点的静态边仍然决定下一步。带 `goto=END` 的 `Command` 则从节点
内部结束分支，这是节点在没有路由器时结束运行的方式。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: lg.Command(update={"v": 1}))
graph.add_node("b", lambda state: {"v": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"v": 0}))          # {'v': 1}
```

第二个节点从未运行：更新已经落地，而 `Command` 没有指定目标，于是走了 `a` 的静态边。

!!! warning "`Command` 属于节点，不属于路由器"
    路由器没有承载更新的通道，所以从 `add_conditional_edges` 返回的 `Command` 会被忽略：引擎在 stderr
    上警告说路由器返回了 `Command`，运行随即结束该分支。请改为从节点返回 `Command`。

## `Send`：每个元素一个任务

`Send` 是动态扇出的原语：它给出节点名和该任务应收到的输入，引擎为每个 `Send` 启动一个任务。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "src",
    lambda state: [lg.Send("worker", {"i": i}) for i in range(3)],
)
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

两件事让这段代码成立。通道上有 reducer，因为同一个 super-step 内三个任务都写它；`last_value` 通道会
拒绝第二次写入。路由器返回的是 `Send` 对象而不是节点名，因此扇出的宽度在运行时才确定。

对象载荷成为 worker 的整个状态；其他 JSON 值则作为原始标量输入交给 worker。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("worker", lambda state: {"items": [state]})
graph.add_conditional_edges(lg.START, lambda state: [lg.Send("worker", 5)])
graph.add_edge("worker", lg.END)

print(graph.compile().invoke({"items": []}))      # {'items': [5]}
```

worker 收到的是 `5`，而不是状态映射。这就是两种载荷形式的区别：对象替换该任务的状态，标量作为输入值
直接交付。

Rust 两种形式都有，另外还能原样发送当前状态，以及为单个任务覆盖超时：

| Rust 调用 | 含义 |
|---|---|
| `Send::to(node)` | 用当前状态运行 `node` |
| `Send::with_arg(node, json!({...}))` | 用该对象作为状态运行 `node` |
| `Send::with_timeout(duration)` | 为这个任务覆盖节点的超时 |
| `Route::send(send)` / `Route::sends([..])` | 从路由器扇出 |
| `NodeOutput::send(send)` | 从节点的返回值扇出 |
| `Command::send(send)` | 让 `Command` 携带发送任务 |

在同一个 super-step 内多次发送同一个节点是扇出而不是循环：一百个 `Send` 就是该步的一百个任务（worker
池会限制同时运行的数量），它们的写入按任务顺序合并，而不是按完成顺序。

## `Send` 还是条件边

两种机制回答的是不同问题，混淆它们通常会导致"本该跑很多项却只跑一项"的扇出代码。

| 需求 | 机制 | 原因 |
|---|---|---|
| 一个后继，由状态选出 | 条件边 | 路由器返回名字，边声明可选项 |
| 一个后继，同时要写状态 | 节点返回 `Command(goto=...)` | 路由器无法携带更新 |
| N 个后继，数量在运行时确定 | 每个元素一个 `Send` | 边是静态的，无法表达动态宽度 |
| N 个后继，各自输入不同 | 带不同参数的 `Send` | 每个任务拿到自己的状态而不是共享状态 |
| 扇出同时还要更新共享状态 | `Send` 加一条 reducer 通道 | worker 写入是同一条通道的一批写入 |
| 带新状态跳回同一节点 | `Command(goto=...)` 或条件边 | 单个 `Send` 是一个任务，不是循环 |

## 选 `Command` 还是 `Send`

`Command` 与 `Send` 都是"覆盖路由"，区别在于变化的是什么：下一个节点，还是任务的个数。

| 情况 | 用什么 |
|---|---|
| 节点知道下一步去哪，且跳转取决于它刚写了什么 | `Command(goto=...)` |
| 分支要在节点内部结束 | `Command(goto=END)` |
| 下一批任务的数量在运行时才确定（对列表做 map） | 每个元素一个 `Send` |
| 每个后续任务需要自己的输入 | 带参数的 `Send` |
| 下一步固定 | 普通边 |
| 下一步取决于状态、但不写任何东西 | 路由器 |

## 用 `Command(resume=...)` 恢复暂停的线程

被 `interrupt()` 暂停的运行，通过把答案交回那个暂停的调用来继续。`Command(resume=...)` 是这种答案的
对象形式，它需要检查点，否则暂停的线程不存在。

```python
import langgraph_rs as lg
from langgraph_rs.types import Command, interrupt


def ask(state):
    answer = interrupt({"question": "approve?"})
    return {"answer": answer}


graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", ask)
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "review-1"}}

paused = app.invoke({"answer": ""}, config)          # 返回时带 __interrupt__
print(paused["__interrupt__"])                        # ask() 抛出的载荷

print(app.invoke(Command(resume="yes"), config))      # {'answer': 'yes'}
```

三条规则让恢复成立。线程 id 定位被暂停的运行；暂停的节点从头重跑，`interrupt()` 调用这次返回恢复值而
不是抛错；恢复值会按中断声明时给出的 schema 校验。不匹配的恢复值让节点失败，而不是被强制转换。

`Command::resume(value)` 是 Rust 里同一对象的构造器，`CompiledGraph::resume_command` 把它应用到某个
线程。`Command::continue_thread()` 是给被静态 `interrupt_before` / `interrupt_after` 钩子暂停的线程
准备的变体，那种暂停没有可交回的值。

## 同样的两个对象在 Rust 里

Rust 直接构造这两个对象：`Send::with_arg` 用于带独立输入的任务，`Command` 用于恢复与更新形式。可编译
的扇出示例是最小的完整程序：

```rust
// examples/subgraph/native_demo.rs — 每个数字一个 Send，然后由 reducer 通道汇合。
StateGraph::<JsonState>::with_schema(schema())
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
    .add_node("reduce", |state: &JsonState| {
        let mut results: Vec<i64> = state.get_as("results").unwrap_or_default();
        results.sort_unstable();
        let total: i64 = results.iter().sum();
        Ok(NodeOutput::new()
            .set("sorted_results", json!(results))
            .set("total", json!(total)))
    })
    .add_subgraph("scaled", child())
    .set_entry_point("dispatch")
    .add_edge("worker", "reduce")
    .add_edge("reduce", "scaled")
    .set_finish_point("scaled")
    .compile()
```

`child()` 是同一示例中先声明的单节点子图，`NUMBERS` 是它的四元素输入列表；这段摘录保留了扇出与随后的边。

`results` 通道用 `reducers::append()` 声明，这正是 worker 任务能在同一个 super-step 内写它的原因。
`dispatch` 返回的 `NodeOutput` 只携带四个 `Send`，没有任何通道写入；调度下一步的正是这些发送任务。

Rust 的 `Command` 携带与 Python 相同的字段，另外多一个父图跳转：

| 字段 | 含义 |
|---|---|
| `resume` | 交给暂停的 `interrupt()` 的值 |
| `update` | 跳转之前应用的通道写入 |
| `goto` | 目标节点；为空表示"走静态边" |
| `sends` | 命令携带的动态任务 |
| `parent` | 从子图内部跳到父图的节点 |

构造器有 `Command::resume(value)`、`Command::continue_thread()`、`Command::goto(node)`、
`Command::goto_parent(node)`、`Command::send(send)` 与 `Command::with_update([...])`；
`From<Command> for NodeOutput` 意味着节点可以返回这两种类型中的任意一种。

## 常见陷阱

| 陷阱 | 后果 | 处理 |
|---|---|---|
| 扇出写入 `last_value` 通道 | 第二个 worker 触发并发更新错误 | 给通道加 reducer |
| `Send` 参数不是对象 | worker 收到标量而不是状态 | 把输入包成对象，或者有意读取标量 |
| 期待 `Send` 按完成顺序写入 | 写入按任务顺序合并，不按完成顺序 | 需要顺序时排序或打标签 |
| 从路由器返回 `Command` | 被忽略，stderr 上出现警告 | 改为从节点返回 |
| 没有检查点就恢复 | 不存在可恢复的暂停线程 | 编译时带 saver，并传入同一个线程 id |
| 把单个 `Send` 当成循环 | 一个任务只运行一次 | 用路由器循环，或每次迭代发一个 `Send` |

## 下一步

- [配置节点](nodes.md) — 运行时上下文、重试、超时、错误处理与缓存
- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
- [概览](../persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
