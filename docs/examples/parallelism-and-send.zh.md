# 并行与 Send

<p class="subtitle">一个 super-step 里跑两个节点，然后按元素扇出任务。</p>

图的扇出有两种方式。一个节点发出多条边，就把所有目标放进同一个 super-step，这是静态扇出。`Send` 在
运行时构造扇出：路由器为每个元素返回一个 `Send`，引擎把它们当作同一个 step 的独立任务来跑。当元素
个数只有运行到中途才知道时，正是第二种方式让 map/reduce 成立。

## 问题

程序为每个数字发一个 worker 任务求平方，由一个 reducer 节点把平方和汇总，再让一个编译好的子图把总和
放大。扇出的宽度来自数据，而不是图的形状。

<figure class="dg">
--8<-- "snippets/diagrams/ex-send-fanout.zh.svg"
<figcaption><strong>图 1。</strong><code>dispatch</code> 为每个数字发一个 <code>Send</code>，
四个 worker 任务在同一个 super-step 运行，<code>append</code> 合并它们的写入，<code>reduce</code>
汇总列表，子图再把总和放大。</figcaption>
</figure>

四个 worker 互相看不见，也看不见父状态：每个任务拿到的是自己那个 `Send` 的载荷，作为该任务的状态。
它们的写入落进 `results` 并通过 `append` 合并。`reduce` 在下一个 super-step 只运行一次，此时四次写入
已经合并完毕，因为从 `worker` 出发的边是按节点、按 super-step 求值，而不是按任务求值。

## 程序

```python
import langgraph_rs as lg

NUMBERS = [3, 8, 1, 6]

graph = lg.StateGraph({"results": "append", "total": "last_value"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"results": [state["number"] ** 2]})
graph.add_node("reduce", lambda state: {"total": sum(state["results"])})
graph.add_edge(lg.START, "dispatch")
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"number": number}) for number in NUMBERS]
)
graph.add_edge("worker", "reduce")
graph.add_edge("reduce", lg.END)

state = graph.compile().invoke({"results": []})
print(sorted(state["results"]), state["total"])
```

```text
[1, 9, 36, 64] 110
```

`dispatch` 不写任何通道；它的路由器返回四个 `Send` 对象。每个 `Send` 指定一个节点并携带一个任务的
输入，所以 `worker` 从自己的载荷里读 `state["number"]`，只写一个平方值。打印时对列表排序，因为并行
写入的落地顺序属于实现细节 —— 契约是合并后的内容，而不是顺序。

## 加一个子图

编译好的图可以当作节点加入。子图在自己的命名空间里运行，它的写入通过 `add_node` 安装的映射回到父图。

```python
import langgraph_rs as lg

child_graph = lg.StateGraph({"total": "last_value", "factor": "last_value", "scaled": "last_value"})
child_graph.add_node("scale", lambda state: {"scaled": state["total"] * state["factor"]})
child_graph.add_edge(lg.START, "scale")
child_graph.add_edge("scale", lg.END)
child = child_graph.compile()

graph = lg.StateGraph({"total": "last_value", "factor": "last_value", "scaled": "last_value"})
graph.add_node("reduce", lambda state: {"total": 110})
graph.add_node("scaled", child)
graph.add_edge(lg.START, "reduce")
graph.add_edge("reduce", "scaled")
graph.add_edge("scaled", lg.END)

print(graph.compile().invoke({"total": 0, "factor": 2, "scaled": 0}))
```

```text
{'factor': 2, 'scaled': 220, 'total': 110}
```

配置了检查点时，子图会继承父图的 saver，因此子图不需要自己的 `compile(checkpointer=...)` 就能恢复。
本例中子图的状态类型与父图一致；状态形状不同的子图要用映射形式，由它把父状态转换成子状态，再把子结果
转回父图的写入。

## 同一张图的 Rust 写法

`Send::with_arg` 构造载荷，`NodeOutput::send` 把它挂到节点输出上，`add_subgraph` 嵌入编译好的子图。

```rust
// examples/subgraph/native_demo.rs —— 同样的扇出与子图在原生 API 上的写法。
use langgraph_rs::{JsonState, NodeOutput, RunConfig, Send, StateGraph, StateSchema, reducers};

fn schema() -> StateSchema {
    StateSchema::dynamic().with_reducer("results", reducers::append())
}

fn build() -> langgraph_rs::CompiledGraph<JsonState> {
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
        .expect("graph compiles")
}
```

子图由同一文件里的 `child()` 构建，返回 `Arc<CompiledGraph<JsonState>>`，正是 `add_subgraph` 要求的
类型。从路由器扇出时改用 `Route::sends([...])`，两种写法都在同一个 super-step 里为每个 `Send` 产生
一个任务。

## 为什么能工作

1. `invoke` 给 `results` 播种 `[]`，`total` 则由 `last_value` 提供默认值。
2. `dispatch` 在第一个 super-step 运行并返回空映射；它的路由器返回四个 `Send`，每个带自己的载荷。
3. 四个 `worker` 任务在第二个 super-step 运行。每个任务只看得到自己的载荷，每次写入都走 `append`。
4. 从 `worker` 出发的边在第三个 super-step 调度一次 `reduce`，此时 `results` 里是四个平方值，
   `reduce` 写入 `total`。
5. 子图节点在自己的命名空间里运行 `scale`，它的写入以 `scaled` 回到父图。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 共享通道没有 reducer | 并发写入导致 `InvalidUpdateError` | 声明 `append` 或其他 reducer |
| 依赖结果的顺序 | 并行写入的落地顺序没有定义 | 比较或打印之前先排序 |
| `dispatch` 节点也写 worker 的通道 | dispatch 的写入与 worker 的写入相撞 | 让分发节点返回空映射 |
| worker 与汇总节点之间没有边 | 汇总节点不会运行，总和缺失 | 把 worker 连到汇合节点 |
| 给子图配自己的 checkpointer | 没有必要，父图会把 saver 传下去 | 子图只调 `compile()` |

## 下一步

- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
- [记忆与 store](memory-store.md) — 活得比线程更久的事实
- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
