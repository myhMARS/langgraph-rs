# 最小状态图

<p class="subtitle">最小的完整图：START、一个节点、END。</p>

一张状态图由三部分组成：保存状态的具名通道、向这些通道返回写入的函数，以及决定下一步运行哪个节点的边。
本页构建最小的可用版本 —— 一个通道、一个节点、两条边 —— 因为后面每一页都默认这三部分已经就位，
不再解释。

## 问题

程序把一个数字加一。真正有意思的是这一步算术外面的形状：输入给通道播种，节点读取通道并返回新的值，
图交回的是合并后的状态，而不是节点的返回值。

<figure class="dg">
--8<-- "snippets/diagrams/ex-minimal-graph.zh.svg"
<figcaption><strong>图 1。</strong>一个通道、一个节点、两条边：<code>START</code> 把运行送进
<code>inc</code>，<code>inc</code> 写入 <code>value + 1</code>，没有剩余任务时运行结束。</figcaption>
</figure>

`START` 与 `END` 是哨兵而不是节点：从 `START` 出发的边标记入口，指向 `END` 的边关闭一条分支。`inc`
是这里唯一的真节点，它拿不到整个状态机 —— 只有通道的只读视图。合并在节点返回之后由通道完成。

## 程序

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))
```

```text
{'value': 1}
```

行为落在三处。映射 `{"value": "last_value"}` 声明一个通道及其合并策略：同一 super-step 内两次写入
到达 `value` 时，最新的那次胜出。`add_node` 接受普通可调用对象，它返回一个写入映射。`compile()`
校验接线并冻结图，返回的对象才是 `invoke`、`stream`、`get_state` 与 `resume` 作用的目标。

## 再加一个节点就多一个 super-step

引擎以 super-step 推进，而不是以节点推进：一个 super-step 跑完它调度的所有任务、合并写入，然后才
查看边。所以再加一个节点就多一个步骤，也多一轮合并。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "steps": "append"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1, "steps": ["inc"]})
graph.add_node("double", lambda state: {"value": state["value"] * 2, "steps": ["double"]})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", "double")
graph.add_edge("double", lg.END)

print(graph.compile().invoke({"value": 3, "steps": []}))
```

```text
{'steps': ['inc', 'double'], 'value': 8}
```

`double` 读到的是 `inc` 写下的 `4`，所以两个节点严格有序。若让两者都从 `START` 出发，它们就落在同一个
super-step 里，该步骤内部的顺序不再有定义 —— 这也是第二个通道用 `append` 而不是 `last_value` 的原因。

## 同一张图的 Rust 写法

原生 API 保留同样的三部分，只是把类型写明确：结构体是状态，它的 `State` 实现是 schema，节点是返回
`NodeOutput` 的闭包。

```rust
// examples/quickstart/native_demo.rs —— 同一张图在原生 API 上的写法。
use langgraph_rs::{NodeOutput, Route, RunConfig, StateGraph, StateSchema, reducers};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DemoState {
    count: i64,
    target: i64,
    steps: Vec<String>,
}

impl langgraph_rs::State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("count")
            .last_value("target")
            .with_reducer("steps", reducers::append())
    }
}

fn build() -> langgraph_rs::CompiledGraph<DemoState> {
    StateGraph::<DemoState>::new()
        .add_node("seed", |state: &DemoState| {
            let target = if state.target > 0 { state.target } else { 3 };
            Ok(NodeOutput::new()
                .set("target", target)
                .set("steps", vec!["seed".to_string()]))
        })
        .add_node("increment", |state: &DemoState| {
            Ok(NodeOutput::new()
                .set("count", state.count + 1)
                .set("steps", vec![format!("increment -> {}", state.count + 1)]))
        })
        .set_entry_point("seed")
        .add_edge("seed", "increment")
        .add_conditional_edges("increment", |state: &DemoState| {
            Ok(if state.count < state.target {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .expect("graph compiles")
}
```

值得点明的差异有两个。`invoke` 接收整个状态（`&DemoState`）而不是部分映射，所以 Python 里的
`invoke({"value": 0})` 在 Rust 里写成 `invoke(&DemoState::default(), …)`，前提是该结构体的 `Default`
就是起点。节点拿到的是 `&DemoState` 这个借用视图，因此「就地修改」是由类型系统排除的，而不是靠约定。

## 为什么能工作

1. `invoke` 用输入给已声明的通道播种。输入里没有的通道不会出现在节点看到的状态里，读它会抛 `KeyError`；
   reducer 在第一次写入到达时提供默认值，这也是 `append` 通道从 `[]` 开始的原因。
2. 调度器运行所有触发条件已满足的任务。只有一条从 `START` 出发的边，所以只有一个任务。
3. 节点返回 `{"value": 1}`，引擎把这个写入合并进 `value` 通道，该通道只保存一个值，最新的写入胜出。
4. `inc` 除了指向 `END` 再无出边，因此没有任务被调度，运行返回合并后的状态。

同一套顺序解释了双节点程序的输出：`inc` 在第一个 super-step 运行（3 变 4），`double` 在第二个运行
（4 变 8），而 `steps` 通道因为 `append` 是合并而不是替换，累积了两次写入。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 没有从 `START` 出发的边 | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` | 编译前补上入口边 |
| 指望拿到节点的返回值 | `invoke` 返回合并后的状态，通道一多两者就不同 | 读通道，而不是读节点 |
| 就地修改状态参数 | 修改被丢弃：节点只通过返回值通信 | 返回写入映射 |
| 读取输入没有传入的通道 | 节点里抛 `KeyError`：通道是缺失的，而不是 `None` | 把第一个节点会读的通道都传进来 |
| 把节点命名为 `__start__` 或 `__end__` | ``ValueError: `__start__` is a reserved node name`` | 换一个节点名 |
| 在 `compile()` 之后继续编辑图 | 编译后的图已冻结，构建器调用只影响构建器 | 构建并编译一次，保留结果 |

## 下一步

- [通道与 reducer](channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
