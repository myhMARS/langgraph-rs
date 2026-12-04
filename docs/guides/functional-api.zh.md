# Functional API

<p class="subtitle">用持久化、中断与流式能力包装普通函数。</p>

Functional API 用运行时能力（持久化、中断、流式）包装普通函数，而不需要描述一张图。当逻辑本身已经是
`if` / `else` 和循环写成的函数、只是想要持久化机制时，用它。

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task
from langgraph_rs.checkpoint.memory import InMemorySaver

@task
def double(n: int) -> int:
    return n * 2

@entrypoint(checkpointer=InMemorySaver())
def workflow(n: int) -> int:
    return double(n).result() + 1

config = {"configurable": {"thread_id": "functional"}}
print(workflow.invoke(3, config))      # 7
```

## Entrypoint 与 task

entrypoint 是调用方执行的函数；task 是它可以 await 或扇出的工作单元。两者合起来不必声明通道就能表达工作流。

```mermaid
flowchart TB
    caller["调用方"] --> entry["entrypoint<br/>def workflow(query)"]
    entry --> t1["task：检索"]
    entry --> t2["task：检索<br/>第二个来源"]
    t1 --> merge["等待两者完成"]
    t2 --> merge
    merge --> t3["task：汇总"]
    t3 --> result["返回值"]
```

## 什么时候用它

| | Graph API | Functional API |
|---|---|---|
| 控制流 | 边与路由 | Python 的 `if` / 循环 / 调用 |
| 状态 | 带 reducer 的共享通道 | 函数之间传递的值 |
| 检查点粒度 | 每个 super-step | 每次 entrypoint 运行，任务结果一并保存 |
| 可视化 | `get_graph()` / Mermaid | 无 |

两者共用同一套运行时、checkpointer 和 store。

## Entrypoint

`@entrypoint(...)` 把函数变成具备编译图表面的对象：`invoke`、`ainvoke`、`stream`、`astream`、
`get_state`、`update_state`、`get_state_history`。

entrypoint 的参数就是运行输入，返回值就是运行输出。带 checkpointer 时每次运行都写检查点，线程因此
可查询、可恢复。

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint
from langgraph_rs.checkpoint.memory import InMemorySaver

@entrypoint(checkpointer=InMemorySaver())
def counter(n: int) -> int:
    return n + 1

config = {"configurable": {"thread_id": "counter"}}
print(counter.invoke(1, config))          # 2
print(counter.get_state(config).values)   # 2
```

## Task

`task` 是一个离散的工作单元。调用即启动，只有在 `.result()` 处才阻塞，所以彼此独立的任务会重叠执行：

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task

@task
def increment(n: int) -> int:
    return n + 1

@task
def double(n: int) -> int:
    return n * 2

@entrypoint()
def workflow(n: int) -> int:
    first, second = increment(n), double(n)   # 两个都先启动，再取结果
    return first.result() + second.result()

print(workflow.invoke(3))                 # (3 + 1) + (3 * 2) = 10
```

带 checkpointer 时，已完成的任务结果存在 entrypoint 的检查点上，恢复的线程会跳过已完成的工作。

## 中断与恢复

`interrupt()` 在 entrypoint 里的行为与节点内完全一致：运行暂停，调用方拿到
`{"__interrupt__": [...]}`，`Command(resume=...)` 通过重跑该函数继续。

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint
from langgraph_rs.checkpoint.memory import InMemorySaver

@entrypoint(checkpointer=InMemorySaver())
def approval(value: str) -> str:
    answer = lg.interrupt("approve?")
    return f"{value}:{answer}"

config = {"configurable": {"thread_id": "approval"}}
print(approval.invoke("x", config))
# {'__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}
print(approval.invoke(lg.Command(resume="yes"), config))   # x:yes
```

## 序列化要求

配置了 checkpointer 时，entrypoint 的输入输出以及每个任务的输出都必须能 JSON 序列化 —— 这正是恢复与
任务结果复用的前提。请使用 dict、list、字符串、数字与布尔值。

## 流式

`values` 模式产出最终值；`updates` 模式产出任务与 entrypoint 的结果。块的形状与 LangGraph 的
Functional API 接近但不完全相同 —— 见[兼容性](../compatibility.md)。

## 下一步

- [异步](async.md) — await 异步节点、并发执行 superstep，并安全地取消
- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
