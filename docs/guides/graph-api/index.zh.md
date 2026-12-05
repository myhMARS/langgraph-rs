# Graph API 概览

<p class="subtitle">把工作流建模为状态、节点与边，然后运行它。</p>

Graph API 是构建 agent 或工作流的显式方式：声明带类型通道的**状态**，编写读取状态、返回更新的**节点**，用
**边**把它们连起来，再用 `compile()` 把结果编译成可调用、可流式、可检查点、可暂停的图。它是画在白板上
的流程图在代码里的形态。

本文档的其余部分都建立在本页的四个对象之上：状态、节点、边，以及编译后的图。

## 心智模型

一次运行有三个活动部件和一个边界。

<div class="dg-grid" markdown>

-   **状态**是一次运行的共享记忆。它是一组具名*通道*，每个通道决定写入如何落入其中（覆盖、追加、
    求和、按 id 合并……）。
-   **节点**是普通函数。节点收到状态的只读视图，返回它想修改的通道的映射。它从不就地修改状态。
-   **边**决定下一步跑谁 —— 静态的（`a → b`），或通过读取状态的路由函数。
-   **super-step** 是推进的单位：一步里被调度的任务全部执行、所有写入合并，*然后*边才选择下一步。

</div>

由此得到两个推论，它们解释了后续页面的大部分行为：

1. **节点永远看不到半个 step。** 同一 super-step 的写入一起可见，这也是并行分支无法互相干扰的原因。
2. **所有可观察的特性都落在同一个边界上。** 检查点、流式更新、中断与协作式停止都发生在 super-step
   *之间*，从不发生在其中。

## 四份声明

一张图是四份声明加一次调用。下图按引入顺序列出它们；后面每个指南都会用到同样的形状。

<figure class="dg">
--8<-- "snippets/diagrams/graph-build-pipeline.zh.svg"
<figcaption><strong>图 1。</strong>状态、节点、边与节点配置这四份声明，被 <code>compile()</code> 校验成一张可调用、可流式、可恢复、可检查的图。</figcaption>
</figure>

| 声明 | 你写什么 | 写在哪里 |
|---|---|---|
| 状态 | 带合并规则的通道 schema | `StateGraph({...})` 或 `TypedDict` |
| 节点 | 函数 `state → writes` | `add_node(name, fn)` |
| 边 | 静态连接与路由函数 | `add_edge`、`add_conditional_edges` |
| 节点配置 | 重试、超时、错误处理、缓存策略 | `add_node` 的关键字参数 |

`compile()` 校验接线 —— 入口存在、每个路由目标都已知 —— 并冻结图，之后不能再编辑。它的产物是一个可运行
对象，其余所有页面讨论的都是这个对象。

## 十五行写出一张完整的图

最小的有用程序：一个通道、一个节点、两条边。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))            # {'value': 1}
```

注意三件事：

- `"last_value"` 是一条**通道策略**：同一 super-step 内两次写入到达该通道时，最新的一次胜出。换成
  `"append"`，`{"value": …}` 就变成列表。
- `START` 与 `END` 是哨兵，不是节点。从 `START` 出发的边是入口；指向 `END` 的边结束一条分支。
- `invoke` 返回的是**最终状态**，不是节点的返回值。节点返回 `{"value": 1}`；合并后的状态也是
  `{"value": 1}`，但通道多了之后两者就会不同。

同一张图，改写成示例中常见的构建器风格：

```python
import langgraph_rs as lg

app = (
    lg.StateGraph({"value": "last_value"})
    .add_node("inc", lambda state: {"value": state["value"] + 1})
    .add_edge(lg.START, "inc")
    .add_edge("inc", lg.END)
    .compile()
)
print(app.invoke({"value": 0}))            # {'value': 1}
```

## super-step 是推进的单位

一次调用先用输入播种通道，然后重复一个 super-step，直到没有任务被调度。下面的循环就是整个执行模型，运行时
的其余部分都是围绕它的记账工作。

<figure class="dg">
--8<-- "snippets/diagrams/super-step-runtime.zh.svg"
<figcaption><strong>图 2。</strong>一个 super-step 内部：被调度的任务全部执行、写入通过通道 reducer 合并、写入检查点，然后边才决定下一步。</figcaption>
</figure>

从左往右读这张图：

| 阶段 | 发生什么 | 你能观察到什么 |
|---|---|---|
| 调度 | 取出这一步排队的任务 | `stream_mode="tasks"` 会列出它们 |
| 执行 | 每个任务用状态调用它的节点；节点返回写入 | 该 step 之后的 `stream_mode="updates"` |
| 合并 | 写入经过每个通道的 reducer | `stream_mode="values"` 看到合并后的状态 |
| 检查点 | 配了 saver 时，这一步被持久化 | `get_state(config)` |
| 路由 | 刚跑过的节点的边选出下一批任务 | `snapshot.next` |

**递归上限**（默认 10007）统计的就是 super-step 的个数。十个节点循环五圈，每圈只算一步，不是五十步。

## 入口、分支与汇合

- **从 `START` 出发一条边** —— 线性图：该节点在第一个 super-step 执行。
- **从 `START` 出发多条边** —— 这些节点在第一个 super-step 并行执行，写入合并一次。
- **从 `START` 出发的条件边** —— 入口在运行时选择；`add_conditional_edges(START, router)` 让图根据输入
  从不同位置开始。
- **多条边指向同一个节点** —— 汇合。目标只运行**一次**，在所有父节点都写入之后，所以它看到的是它们的
  合并状态。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": lambda left, right: left + right})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("join", lambda state: {"seen": ["join"]})
graph.add_edge(lg.START, "a")          # 两者都在 super-step 1 执行
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")            # join 在 super-step 2 执行
graph.add_edge("b", "join")            # ……只执行一次，两次写入都可见
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"seen": []}))    # {'seen': ['a', 'b', 'join']}
```

## 循环与递归上限

循环就是一条往回指的边，通常藏在路由函数后面。

<figure class="dg">
--8<-- "snippets/diagrams/control-flow-loop.zh.svg"
<figcaption><strong>图 3。</strong>路由器在结束运行与再走一遍同一条边之间选择。步数预算是循环的护栏：用尽时运行抛出 <code>GraphRecursionError</code>，而不是一直挂着。</figcaption>
</figure>

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")   # 永远循环

try:
    graph.compile().invoke({"n": 0})
except GraphRecursionError:
    print("recursion limit hit")     # 默认 10007 个 super-step
```

给 `invoke` 传 `{"recursion_limit": 25}` 设置单次运行的预算，或用 `compile(recursion_limit=25)` 给该图的
每次运行设默认值。

## `compile()` 检查什么

编译是接线错误暴露的地方 —— 在任何状态被写入之前，也在用户看到半成品运行之前。

| 错误 | 你会得到 |
|---|---|
| 没有从 `START` 出发的边 | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| 路由器返回的键不在 `path_map` 里 | `RuntimeError: invalid route from …: router returned … which is not present in the path map` |
| 路由器返回 `None` | `ValueError: Branch did not return a valid destination` |
| 同一 step 内同一通道写两次且没有 reducer | 运行时的 `InvalidUpdateError` |
| 在 `compile()` 之后编辑图 | 图已冻结；请在编译前添加节点 |

!!! tip "编译一次，运行多次"
    `compile()` 刻意是终局性的：它是图从「构建器」变成「可运行对象」的那一刻。请在 import 时构建图、
    编译一次、保留结果 —— 生产环境的指南正是这么做的。

## 用 Rust 写同一张图

Rust crate 才是运行时的本体，Python 绑定与它一一对应。状态是普通结构体，schema 是 trait 实现，节点是
返回 `Result<NodeOutput>` 的闭包，`compile()` 返回 `CompiledGraph`。

```rust
use langgraph_rs::{NodeOutput, RunConfig, State, StateGraph, StateSchema};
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
        .add_node("inc", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("inc")
        .compile()
        .unwrap();

    let output = graph.invoke(&Counter::default(), &RunConfig::new()).unwrap();
    assert_eq!(output.value, 1);
}
```

这段代码就是可编译的示例 `examples/quickstart/docs_snippet.rs`，[快速上手](../../getting-started/quickstart.md)
逐字包含它，因此它不会与代码脱节。

## 什么时候用 Graph API

| 你想要 | 用 |
|---|---|
| 多个步骤读写同一份显式共享状态 | Graph API |
| 可见的分支、环与并行 super-step | Graph API |
| 在指定点暂停等待人工输入 | Graph API |
| 一串 `@task` 调用组成的直线流水线 | [Functional API](../functional-api.md) |
| 没有共享状态的快速脚本 | 两者都不用 —— 普通函数就够了 |

Graph API 是 agent 的默认选择，因为 agent 本质上是一个带状态的循环；Functional API 是那些并非循环的部分的
备用出口。

## 相关页面

| 部分 | 页面 |
|---|---|
| 状态：通道、reducer、消息、输入/输出 schema | [定义与更新状态](state.md) |
| 边：顺序、分支、循环与递归上限 | [组合顺序、分支与循环](control-flow.md) |
| `Command` 与 `Send`：携带更新或独立输入的路由 | [使用 `Send` 与 `Command`](send-command.md) |
| 节点：运行时上下文、重试、超时、错误处理、缓存 | [配置节点](nodes.md) |
| 编译后的图的图片 | [可视化你的图](visualize.md) |
| 一张能跑的图需要的决定，做成清单 | [Graph API 建设清单](checklist.md) |

## 同样的概念在 LangGraph 里

| 本库 | LangGraph 1.2.25 |
|---|---|
| `StateGraph({...})` / `StateGraph(TypedDict)` | `StateGraph(State)` |
| `"last_value"`、`"append"`、`"add"`、`"messages"` | `LastValue`、`BinaryOperatorAggregate`、`add_messages` |
| `add_edge`、`add_conditional_edges` | 相同 |
| `START`、`END` | 相同 |
| `compile(checkpointer=…)` | 相同 |
| 10007 步递归上限 | `DEFAULT_RECURSION_LIMIT` |

[与 LangGraph 对照](../../comparison/index.md)会用两个库跑同样的程序并对比输出。

## 下一步

- [Graph API 建设清单](checklist.md) — 一张能跑的图需要的决定，做成清单
- [定义与更新状态](state.md) — 声明通道、reducer、消息与 schema 分层
- [组合顺序、分支与循环](control-flow.md) — 顺序、分支、循环与递归上限
