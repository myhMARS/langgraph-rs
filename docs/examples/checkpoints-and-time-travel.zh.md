# 检查点与时间旅行

<p class="subtitle">重放一个线程，并从更早的步骤分叉。</p>

checkpointer 以线程 id 为单位保存每个 super-step 的状态。正是这份历史让时间旅行成立：一个线程可以
逐步查看、从更早的检查点重放，或带着不同的输入分叉，而原有的历史行保持不动。

## 问题

图把一个值自增。用内存 saver 编译并在固定的 `thread_id` 上调用之后，它会留下一小段历史。接下来有两件
事值得做：按新到旧读取这段历史；以及从更早的那一行再跑一次，在同一线程上看到不同的结果。

<figure class="dg">
--8<-- "snippets/diagrams/ex-checkpoint-timeline.zh.svg"
<figcaption><strong>图 1。</strong>每个 super-step 都在线程 id 下写一个检查点；历史按新到旧排列，
用更早的 checkpoint id 会分叉出一条新分支，原有历史行不受影响。</figcaption>
</figure>

线程是持久化的单位，所以同一张图在同一个 `thread_id` 上调用两次会接着同一段运行继续，而换一个
`thread_id` 则从零开始。检查点携带通道值、仍被调度的任务，以及把它和父检查点连起来的 id。

## 程序

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

rows = [(row["metadata"]["step"], row["values"]) for row in app.get_state_history(config)]
print(rows)

old = list(app.get_state_history(config))[1]
fork = {
    "configurable": {
        "thread_id": "h",
        "checkpoint_id": old["config"]["configurable"]["checkpoint_id"],
    }
}
print(app.invoke({"value": 10}, fork))

snapshot = app.get_state(config)
print(snapshot["values"], snapshot["next"])
```

```text
[(1, {'value': 1}), (0, {'value': 0}), (-1, {})]
{'value': 11}
{'value': 11} ()
```

一次运行出现三行：step `1` 是节点执行之后的状态，step `0` 是由输入播种的状态，step `-1` 是线程起始
时的空检查点。分叉同时给出更早的 `checkpoint_id` 与线程 id，于是运行从 `{'value': 0}` 开始、把 `10`
合并上去，得到 `11`。最后的 `next` 为空，这就是已结束线程表示「没有待调度任务」的方式。

## 不跑节点也能写状态

`update_state` 直接写一个检查点。修正某个值、给暂停的线程重新定向，或者写入节点无法产生的初始状态，
靠的都是它。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
thread = "t-1"
print(app.invoke({"count": 0}, thread_id=thread))
print(app.invoke({"count": 41}, thread_id=thread))

app.update_state(thread, {"count": 7})
snapshot = app.get_state(thread)
print(snapshot["values"], snapshot["next"])

print(app.invoke(None, thread_id=thread))
print(len(list(app.get_state_history(thread))))
```

```text
{'count': 1}
{'count': 42}
{'count': 7} ()
{'count': 7}
7
```

第二次 `invoke` 先读取该线程最新的检查点，所以 `count: 41` 是对已存状态的部分写入，节点把它自增成
`42`。`update_state` 不运行节点就追加一个检查点；由于它没有调度任何任务，`next` 为空，
`invoke(None, …)` 只是返回已存状态，不会第三次运行节点。

## 同一张图的 Rust 写法

原生 API 提供同样的 checkpointer、同样的历史与同样的 `update_state`；肉眼可见的差异是 `invoke`
接收整个状态，所以续跑一个线程要先读取最新的快照。

```rust
// examples/checkpointing/native_demo.rs —— 同一个线程在原生 API 上的写法。
use std::sync::Arc;

use langgraph_rs::{CompileOptions, InMemorySaver, NodeOutput, RunConfig, START, StateGraph};
use serde_json::{Value, json};

fn build() -> langgraph_rs::CompiledGraph<langgraph_rs::JsonState> {
    use langgraph_rs::{JsonState, StateSchema};
    StateGraph::<JsonState>::with_schema(
        StateSchema::dynamic().with_reducer("log", langgraph_rs::reducers::append()),
    )
    .add_node("increment", |state: &JsonState| {
        let count: i64 = state.get_as("count").unwrap_or_default();
        Ok(NodeOutput::new()
            .set("count", count + 1)
            .set("log", json!([format!("count={}", count + 1)])))
    })
    .add_edge(START, "increment")
    .set_finish_point("increment")
    .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
    .expect("graph compiles")
}
```

同一文件接下来依次调用 `graph.get_state(thread)`、把计数设为 `42` 的 `graph.update_state(thread, …)`，
以及 `graph.get_state_history(thread)`。Python 绑定把这个差异隐藏起来：它把部分输入合并到已存状态上，
这正是 LangGraph 程序期待的行为。

## 为什么能工作

| 调用 | 做什么 | 需要什么 |
|---|---|---|
| `compile(checkpointer=…)` | 给编译好的图挂上 saver | 运行时提供线程 id |
| `invoke(input, config)` | 运行，并为每个 super-step 存一个检查点 | `configurable` 里的 `thread_id` |
| `get_state(config)` | 读取该线程最新的快照 | saver |
| `get_state_history(config)` | 按新到旧遍历快照 | saver |
| `update_state(thread, updates)` | 不运行节点就写一个检查点 | saver |
| `invoke(input, fork_config)` | 从 `checkpoint_id` 指定的检查点开始运行 | 历史里的检查点 id |

1. 第一次 `invoke` 在 step `0` 写入输入检查点，在 step `1` 写入结果检查点。
2. 历史按新到旧走过这些行，`metadata["step"]` 指出每一行由哪个 super-step 产生。
3. 分叉沿用线程 id，但指定更早的检查点，因此运行从已存值开始，并把新输入合并上去。
4. 原有的历史行仍然可读，所以分叉是分支，而不是回滚。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 配了 checkpointer 却没有 `thread_id` | 运行失败，错误信息点名 `thread_id`、`checkpoint_ns` 与 `checkpoint_id` | 每次调用的 config 里都带 `thread_id` |
| 把 `get_state_history` 当列表用 | 它是生成器，索引会抛 `TypeError` | 用 `list(…)` 包起来，或取 `next(…)` |
| 以为步骤号从 `1` 开始 | 输入检查点是 step `0`，空检查点是 `-1` | 读 `metadata["step"]`，不要自行推算 |
| 指望 `update_state` 运行节点 | 它只记录检查点、不调度任务，`next` 为空 | 还有活要干时，后面再跟一次 `invoke` |
| 就地修改快照 | 快照是已存状态的副本 | 通过 `update_state` 写，而不是改快照 |
| 分叉时没给 `checkpoint_id` | 运行从最新检查点继续，而不是指定的那个 | 从历史行里取 id |

## 下一步

- [记忆与 store](memory-store.md) — 活得比线程更久的事实
- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
