# 提前停止运行

<p class="subtitle">在 super-step 边界停下，保留已完成的工作。</p>

运行是协作式停止的：引擎在 super-step 之间检查一个控制对象，所以正在执行的节点会跑完、它的写入会提交，
线程仍然可以恢复。没有任何东西被强杀，也没有已提交的写入丢失 —— 这正是「排空」与「中止」的区别。

## 问题

一次长运行必须在配额耗尽时让出，而已经完成的工作要能熬过这次停止。程序在节点内部排空运行，查看它停在
哪里，然后在同一个线程上把剩下的活做完。

<figure class="dg">
--8<-- "snippets/diagrams/ex-drain-boundary.zh.svg"
<figcaption><strong>图 1。</strong>请求在当前 super-step 之后的边界被接受，错误携带原因，快照保留
已提交的值，而 <code>next</code> 指向没有运行的工作。</figcaption>
</figure>

检查位于 super-step 之间，而不是内部。节点运行期间无法被打断，所以一个长节点会把停止延后它自身的时长；
换来的好处是，运行的状态永远是已提交的状态。

## 程序

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained
from langgraph_rs.runtime import get_runtime


def first(state):
    get_runtime().control.request_drain("quota exhausted")
    return {"value": state["value"] + 1, "steps": ["first"]}


def second(state):
    return {"value": state["value"] + 1, "steps": ["second"]}


graph = lg.StateGraph({"value": "last_value", "steps": "append"})
graph.add_node("first", first)
graph.add_node("second", second)
graph.add_edge(lg.START, "first")
graph.add_edge("first", "second")
graph.add_edge("second", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "drain-in-node"}}

try:
    app.invoke({"value": 0, "steps": []}, config)
except GraphDrained as error:
    print("drained:", error.reason)

snapshot = app.get_state(config)
print(snapshot["values"], snapshot["next"])
print(app.invoke(None, config))
```

```text
drained: quota exhausted
{'steps': ['first'], 'value': 1} ('second',)
{'steps': ['first', 'second'], 'value': 2}
```

`first` 完整运行完，写入在引擎注意到请求之前就已提交，所以检查点里是 `value: 1` 与
`steps: ['first']`。`next` 是 `('second',)`，即从未运行的节点。用 `invoke(None, …)` 恢复会从停下的
位置继续，以 `value: 2` 结束，并且不会重跑 `first`。

## 从调用方排空

如果调用方事先就知道这次运行该停，可以在开始之前排空，既不需要额外线程，也不需要时序配合。

```python
import langgraph_rs as lg

control = lg.RunControl()
control.request_drain("cancel before start")

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "pre"}}
try:
    app.invoke({"value": 0}, config, control=control)
    print("completed")
except Exception as error:
    print(type(error).__name__)

print(app.get_state(config)["next"])
```

```text
GraphDrained
('__start__',)
```

`next` 指向入口点，因为什么都没运行：第一次检查时请求已经可见。同一个 `RunControl` 对象可以交给多次
运行，`drain_reason()` 返回调用方给出的原因。

## 三种「停止」

| 动作 | 对运行的影响 | 调用方看到 |
|---|---|---|
| `control.request_drain("原因")` | 在下一个边界停下，保留已提交的 super-step，可恢复 | 带 `reason` 的 `GraphDrained` |
| 放弃流（`close()`，或从流里 `break`） | 同样是边界停止，保留已有进度 | 流在最后几块之前结束 |
| 取消任务（`task.cancel()`） | 节点跑完、结果丢弃，恢复时该节点重跑 | `CancelledError` |

前两种是优雅形态：线程保持一致，下一次调用接着它继续。第三种是取消，在飞的 super-step 被丢弃。

## 为什么能工作

1. `request_drain(reason)` 在控制对象上置一个标记；它不是打进某个线程的信号。
2. 引擎在 super-step 之间检查这个标记，所以正在运行的 step 会完成，它的写入正常合并。
3. 检查失败时以 `GraphDrained { reason }` 结束运行，此时已完成步骤的检查点已经写好。
4. `invoke(None, config)` 读取最新的检查点，看到 `next = ('second',)`，于是只调度没有运行的那部分。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 指望节点执行到一半就停 | 节点会跑到底，停止发生在之后 | 长节点若在意时长，就在内部检查控制对象 |
| 没有 checkpointer 就排空 | 没有已提交状态可供恢复 | 需要可恢复的停止时用 saver 编译 |
| 把 `GraphDrained` 当成失败 | 它是协作式停止，不是图中的错误 | 与其他错误分开捕获 |
| 以为停下后 `next` 为空 | `next` 指出没有运行的工作 | 用 `invoke(None, …)` 续跑，或查看 `next` |
| 换一个线程 id 去恢复 | 新线程从零开始 | 用同一个 `thread_id` 恢复 |

## 下一步

- [构建检索 agent](agentic-rag.md) — 由模型决定是否检索的 agent 循环
- [构建查询 agent](sql-agent.md) — 由模型编写查询、而不是检索文本的 agent 循环
- [案例](../case-studies.md) — 六个可运行程序，以及各自背后的指南
