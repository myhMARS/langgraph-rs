# Graph API 概览

<p class="subtitle">把工作流建模为状态、节点与边。</p>

Graph API 把工作流建模成一张图：**状态**是一组通道，**节点**是读取状态并返回写入的函数，**边**决定下一步
跑谁。当你要显式的共享状态与可见的控制流时，用它。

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

## 下一步

- [定义与更新状态](state.md) —— 先从状态的形状开始。
- [工作流与智能体](../workflows-and-agents.md) —— 这些原语搭出的六种形状。
- [组合顺序、分支与循环](control-flow.md) —— 然后是控制流。
- [持久化](../persistence/index.md) —— 把每个 super-step 的产物存下来。