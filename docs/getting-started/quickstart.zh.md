# 快速开始

先跑通第一张图，两种语言各一份。后续所有文档都建立在这两个片段之上。

## Rust

状态是任意 `Clone + Default + Serialize + Deserialize` 类型，由 `State::schema` 声明有哪些通道、
写入如何合并。

```rust
use langgraph_rs::{NodeOutput, Route, RunConfig, State, StateGraph, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let graph = StateGraph::<Counter>::new()
        .add_node("increment", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("increment")
        .add_conditional_edges("increment", |state: &Counter| {
            Ok(if state.value < 3 {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .unwrap();

    let output = graph.invoke(&Counter::default(), &RunConfig::new()).unwrap();
    assert_eq!(output.value, 3);
}
```

## Python

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 1}
```

把已有的 LangGraph 程序迁移过来，只需要改 import：

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## 引擎做了什么

1. `invoke` 把输入经通道的 reducer 写入，生成第一个 superstep；
2. `increment` 执行，返回**写入**（`{"value": 1}`），引擎把它合并进通道；
3. 计算条件边，值没到 3 就路由回 `increment`；
4. 没有待执行任务时运行结束，返回最终状态。

"一批节点执行完到下一批开始"之间就是一个 **superstep** —— 检查点、流式输出、中断都以它为粒度。
完整流程见[架构](../architecture.md)。

## 加上检查点

没有检查点的图是无状态的：不落盘，`interrupt()` 也没有可恢复的位置。

```python
import langgraph_rs as lg

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "demo"}}

app.invoke({"value": 0}, config)
print(app.get_state(config).values)          # {'value': 1}
print([row.metadata["step"] for row in app.get_state_history(config)])
```

## 下一步

- [示例](../examples/index.md) —— 十个可直接运行的片段，覆盖主要能力。
- [状态与通道](../guides/state-and-channels.md) —— reducer、topic、消息、屏障。
- [中断与恢复](../guides/interrupts.md) —— 暂停、取输入、继续跑。
- [兼容性](../compatibility.md) —— 哪些与 LangGraph 完全一致、哪些不一致。