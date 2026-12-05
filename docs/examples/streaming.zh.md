# 流式观察一次运行

<p class="subtitle">同一次运行，用 values、updates、custom 数据块观察。</p>

流把一次调用变成一串数据块，每一块都带着产生它的模式。这些模式是同一段运行的不同视角：某个节点写了什么、
一个 super-step 之后的完整状态、节点自行发出的事件，或者任务背后的调度细节。`invoke` 只返回最后那个
视角，其余都被丢掉。

## 问题

一条三节点流水线用 `invoke` 观察是不透明的：只有最终状态回来。进度条需要边跑边拿到中间写入，界面则需要
根本不属于状态的事件 —— 一个百分比、一个 token、一次工具调用的开始。两者都是流，只是模式不同。

<figure class="dg">
--8<-- "snippets/diagrams/ex-stream-modes.zh.svg"
<figcaption><strong>图 1。</strong>同一次运行的四种视角：每个节点一个 <code>updates</code> 数据块、
每个 super-step 一个 <code>values</code> 数据块、节点内部发出的 <code>custom</code> 事件，以及
<code>tasks</code> 的调度细节。</figcaption>
</figure>

数据块的形状来自执行模型。一个 step 跑完它的任务、合并写入，然后下一个 step 才开始，所以 `updates` 一次
一个节点到达，而 `values` 一次一个 super-step 到达，并且第一块就是输入。

## 程序

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "log": "append"})
graph.add_node("a", lambda state: {"value": 1, "log": ["a"]})
graph.add_node("b", lambda state: {"value": 2, "log": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0, "log": []}, stream_mode="updates")))
print(list(app.stream({"value": 0, "log": []}, stream_mode="values")))
print([mode for mode, _ in app.stream({"value": 0, "log": []}, stream_mode=["updates", "values"])])
```

```text
[{'a': {'log': ['a'], 'value': 1}}, {'b': {'log': ['b'], 'value': 2}}]
[{'log': [], 'value': 0}, {'log': ['a'], 'value': 1}, {'log': ['a', 'b'], 'value': 2}]
['values', 'updates', 'values', 'updates', 'values']
```

`updates` 数据块以节点名为键，内容正是该节点返回的东西，所以 `a` 报告的是 `log: ['a']`，而不是
累积后的列表。`values` 数据块是完整状态，这也是 `log` 在三块之间不断变长的原因。传入模式列表会把它们
交织起来，每一项都是 `(mode, payload)` 对 —— 第三次打印只保留标签，好让顺序可见。

## 自定义事件

custom 模式承载状态表达不了的内容。节点调用 `custom(value)`，调用方按顺序收到这个值，而它从不进入状态。

```python
import langgraph_rs as lg


def score(state):
    lg.custom({"progress": 0.5})
    return {"value": state["value"] * 2}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("score", score)
graph.add_edge(lg.START, "score")
graph.add_edge("score", lg.END)

print(list(graph.compile().stream({"value": 1}, stream_mode="custom")))
```

```text
[{'progress': 0.5}]
```

没有任何 `custom` 调用的运行在 custom 模式下返回空列表而不是报错，所以消费方可以无条件地订阅这个模式。
`message()` 是同一族的另一个助手：它发出模型 token 数据块，由 `messages` 模式收集。

## 同一张图的 Rust 写法

`graph.stream` 把一次运行的数据块作为 `Vec<StreamChunk>` 返回，调用方按自己需要的变体匹配。

```rust
// examples/streaming/native_demo.rs —— 通过原生 API 取 updates 流。
use langgraph_rs::{
    NodeOutput, RunConfig, START, State, StateGraph, StateSchema, StreamChunk, reducers,
};

fn collect(graph: &langgraph_rs::CompiledGraph<DemoState>) -> Vec<Value> {
    let chunks = graph
        .stream(&DemoState::default(), &RunConfig::new())
        .expect("graph streams");
    chunks
        .into_iter()
        .filter_map(|chunk| match chunk {
            StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
            _ => None,
        })
        .collect()
}
```

原生 API 的流是拉取式且收集好的：`stream` 返回全部数据块，`stream_with(sink)` 则把数据块交给闭包。
这里没有 `impl Stream`，也没有 `next().await` 游标 —— `async` 执行器提供的同样是「收集或回调」这一对。

## 为什么能工作

| 模式 | 每块对应 | 携带内容 |
|---|---|---|
| `values` | 一个 super-step，含输入 | 完整状态 |
| `updates` | 一个节点 | 只有该节点的写入 |
| `custom` | 一次 `custom(value)` 调用 | 状态之外的值 |
| `messages` | 一次 `message(value)` 调用 | 模型 token 与消息增量 |
| `tasks` | 任务的开始与结束 | 任务 id、节点、输入、结果、错误 |
| `debug` | 调度与检查点事件 | 内部载荷 |
| `checkpoints` | 一次检查点写入 | 检查点 id 与载荷 |
| `tools` | 一次工具事件 | `tool-started`、`tool-finished`、`tool-error` |

1. `invoke` 就是同一次运行，只是丢掉所有数据块；它的返回值是最后一块 `values`。
2. `stream` 运行图并在每个 step 完成时交出数据块，所以第一块在最后一个节点运行前就已经到达。
3. 选一个模式会过滤整条流；选一组模式则按事件发生的顺序交织。
4. 中断没有自己的模式，因此在任何选择下都会被转发 —— 只订阅了 `updates` 的消费方，在运行暂停时依然会
   收到一条 `__interrupt__`。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 把 `updates` 当完整状态读 | 一块只有一个节点的写入，不是合并后的状态 | 需要完整状态时用 `values` |
| 忘了 `values` 从输入开始 | 第一块是播种后的状态，而不是节点结果 | 跳过第一块，或检查它的 step |
| 选了多种模式却按裸载荷处理 | 每一项都是 `(mode, payload)` 对 | 解包 |
| 在没有 `custom` 调用的图上等 custom 块 | 该模式下流为空 | 发出事件，或订阅其他模式 |
| 以为 `AsyncStateGraph.astream` 是增量的 | 它收集整次运行的数据块 | 需要增量送达时用 `StateGraph` 加异步节点 |
| 在节点里阻塞以观察进度 | 数据块在 step 边界产生，而不是步中产生 | 从节点发出 `custom` 事件 |

## 下一步

- [异步节点](async-nodes.md) — await 节点与并发的 super-step
- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
- [构建检索 agent](agentic-rag.md) — 由模型决定是否检索的 agent 循环
