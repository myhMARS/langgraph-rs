# Graph API 概览

<p class="subtitle">把工作流建模为状态、节点与边。</p>

Graph API 把工作流建模成一张图：**状态**是一组通道，**节点**是读取状态并返回写入的函数，**边**决定下一步
跑谁。需要显式的共享状态与可见的控制流时使用它。

## 一张图由哪些部分组成

一张图是四份声明加一次调用：带合并规则的通道、节点函数、它们之间的边，以及负责校验组合并返回可运行图的
`compile()`。

```mermaid
flowchart LR
    channels["状态 schema<br/>通道到合并规则"] --> builder["StateGraph<br/>add_node / add_edge"]
    nodes["节点函数<br/>状态到写入"] --> builder
    edges["边<br/>静态与条件"] --> builder
    builder --> compile["compile()<br/>校验并冻结"]
    compile --> runnable["已编译的图<br/>invoke / stream / 恢复"]
```

## 图与 super-step

执行以 **super-step** 为单位推进：一步里被调度的节点全部执行、写入合并进状态，然后边才决定下一步。
同一个 super-step 内的节点并行执行；串行的节点分属不同的 super-step。没有节点被调度时运行结束。

这个边界也正是被检查点、被流式、被中断的粒度 —— 所以"在两个 super-step 之间暂停"就等于"一步的节点
合并完之后暂停"。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## 各个部分

| 部分 | 页面 |
|---|---|
| 状态：通道、reducer、消息、输入/输出层 | [定义与更新状态](state.md) |
| 边：顺序、分支、循环与递归上限 | [组合顺序、分支与循环](control-flow.md) |
| `Command` 与 `Send`：携带更新或独立输入的路由 | [使用 `Send` 与 `Command`](send-command.md) |
| 节点：重试、超时、错误处理、缓存与元数据 | [配置节点](nodes.md) |

## 入口

从 `START` 出发的边就是入口：一条边是单入口图，多条边会让这些节点在第一个 super-step 并行执行。
`add_conditional_edges(START, router)` 可以在运行时选择入口。

`END` 结束一条分支；所有分支都到达 `END` 时运行结束。

## `compile()` 检查什么

编译是接线错误暴露的地方，在任何状态被写入之前：

| 错误 | 报错 |
|---|---|
| 没有从 `START` 出发的边 | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| 条件边路由器返回的名字不在 `path_map` 里 | `RuntimeError: invalid route from ...: router returned ... which is not present in the path map` |
| 同一 super-step 内同一通道写两次且没有 reducer | 运行时的 `InvalidUpdateError` |

`compile()` 同时会冻结图：之后不能再添加节点或边。

## 一个 super-step 怎么跑

1. 调度器取出这一步排队的任务。
2. 每个任务各自执行；节点收到状态，返回写入。
3. 这一步的所有任务都返回后，写入通过通道的 reducer 合并。
4. 写入检查点（配了 checkpointer 时）。
5. 刚跑过的节点的边决定下一步。

第 2 步与第 3 步之间什么都不会对外可见：节点永远看不到"半个 step"。这也正是 `interrupt()`、协作式停止
与所有流模式所报告的边界。

## 下一步

- [Graph API 建设清单](checklist.md) — 一张能跑的图需要的决定，做成清单
- [定义与更新状态](state.md) — 声明通道、reducer、消息与 schema 分层
- [组合顺序、分支与循环](control-flow.md) — 顺序、分支、循环与递归上限
