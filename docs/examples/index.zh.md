# 示例

<p class="subtitle">十个可直接运行的示例，覆盖全部能力面。</p>

每个片段都独立可运行（`PYTHONPATH` 指向组装好的包即可），右侧注释是实际输出。

更完整的对照 demo（同一功能的 **LangGraph 参考实现 / Python 绑定 / Rust 原生** 三份等价代码 + 一致性校验脚本）
在仓库的 [`examples/`](https://github.com/myhMARS/langgraph-rs/tree/master/examples) 目录下。

<div class="grid cards" markdown>

-   __1. 最小状态图__

    ---

    一个节点、一条边、一个有类型的通道。

    [:octicons-arrow-right-24: 阅读](#1)

-   __2. 通道与 reducer__

    ---

    `last_value`、自定义 reducer，以及未写入通道的默认值。

    [:octicons-arrow-right-24: 阅读](#2-reducer)

-   __3. 条件路由__

    ---

    路由到条件满足为止的循环。

    [:octicons-arrow-right-24: 阅读](#3)

-   __4. 中断__

    ---

    在节点内暂停、查看状态、带着答案继续。

    [:octicons-arrow-right-24: 阅读](#4-human-in-the-loop)

-   __5. 流式输出__

    ---

    一次运行里的 `values`、`updates` 与 `custom` 数据块。

    [:octicons-arrow-right-24: 阅读](#5)

-   __6. 检查点与时间旅行__

    ---

    重放一个线程，并从更早的步骤分叉。

    [:octicons-arrow-right-24: 阅读](#6)

-   __7. 并行与 `Send`__

    ---

    同一 super-step 里的两个节点，然后按元素扇出。

    [:octicons-arrow-right-24: 阅读](#7-send)

-   __8. 记忆__

    ---

    把跨线程的事实放进 store。

    [:octicons-arrow-right-24: 阅读](#8-store)

-   __9. 异步节点__

    ---

    await 节点，并并发执行 super-step。

    [:octicons-arrow-right-24: 阅读](#9)

-   __10. 协作式停止__

    ---

    在 super-step 边界停下，保留已完成的工作。

    [:octicons-arrow-right-24: 阅读](#10)

</div>

## 1. 最小状态图

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## 2. 通道与 reducer

`"append"` 让每次写入追加到列表；也可以直接传 Python 函数作为 reducer。

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
print(graph.compile().invoke({"items": ["a"]}))  # {'items': ['a', 'b']}

# TypedDict + Annotated 的写法同样可用
class State(TypedDict, total=False):
    total: Annotated[int, operator.add]

g2 = lg.StateGraph(State)
g2.add_node("n", lambda state: {"total": 5})
g2.add_edge(lg.START, "n")
g2.add_edge("n", lg.END)
print(g2.compile().invoke({"total": 10}))        # {'total': 15}
```

## 3. 条件路由（循环）

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges(
    "a", lambda state: "stop" if state["n"] >= 2 else "a"
)
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

## 4. 中断（human-in-the-loop）

`interrupt()` 抛出的值会落进 `__interrupt__`；恢复时 `Command(resume=...)` 的返回值就是
`interrupt()` 的返回值，节点随后**从头重跑**（所以有副作用的节点要幂等）。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "ex"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

## 5. 流式输出

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

节点内还可以用 `lg.custom(...)` 发自定义事件，用 `stream_mode="custom"` 消费；`messages` 模式按 token 发放。

## 6. 检查点与时间旅行

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

# 历史按新→旧排列，metadata["step"] 是当时的步数
print([(row.metadata["step"], row.values) for row in app.get_state_history(config)])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

# 从某个检查点分叉：先拿到它的 id，再带 checkpoint_id 重跑
row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "h", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(app.invoke({"value": 10}, fork))            # {'value': 11}
```

## 7. 并行与 `Send` 扇出

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

`Send` 的每个任务并行执行，写入按 reducer 合并；`stream_mode="tasks"` 可以看到每个任务的开始/结束。

## 8. 记忆（store）

```python
import langgraph_rs as lg

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = lg.StateGraph({"hit": "last_value"})
graph.add_node("n", use_store)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"hit": 0}))                     # {'hit': 1}
```

节点里也可以 `from langgraph_rs.config import get_store` 直接取（未配置 store 时返回 `None`）。
`runtime.store` 兼容 `BaseStore` 协议（`batch` / `abatch` / `isinstance`）。

## 9. 异步节点

```python
import asyncio
import langgraph_rs as lg

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("n", slow)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))     # {'value': 1}

async def main():
    return [c async for c in app.astream({"value": 0}, stream_mode="updates")]

print(asyncio.run(main()))                        # [{'n': {'value': 1}}]
```

`async` 节点用 `StateGraph` 即可；`AsyncStateGraph` 是本扩展额外的构建器（其 `astream` 为收集式，
见[兼容性页](../compatibility.md)）。

## 10. 协作式停止

引擎无法在节点执行中途打断（节点跑在工作线程上），所以"停止"是**协作式**的：在下一个 superstep
边界停手，已完成的 superstep 写入保留，线程可继续 `invoke(None)`。

```python
import threading
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stop"}}
outcome = {}

def run():
    try:
        app.invoke({"value": 0}, config, control=control)
        outcome["result"] = "completed"
    except GraphDrained as exc:
        outcome["result"] = f"drained: {exc.reason}"

thread = threading.Thread(target=run)
thread.start()
control.request_drain("user stop")
thread.join()

print(outcome["result"])                 # 'drained: user stop'（或 'completed'，取决于时机）
snapshot = app.get_state(config)
print(snapshot.next)                     # 停手位置：('__start__',) / ('b',) / ()
print(app.invoke(None, config))          # 续跑到底：{'value': 2}
```

三种"停手"的行为：

| 动作 | 效果 |
|---|---|
| `control.request_drain("原因")` | 边界停手，抛 `GraphDrained`，**保留**已完成 superstep，可续跑 |
| 放弃流（`stream()` 后 `close()`，或 `astream` 里 `break`） | 同样边界停手，保留进度 |
| `task.cancel()`（取消 `ainvoke`） | 抛 `CancelledError`，**丢弃**在飞的 superstep（与 LangGraph 一致） |

节点内也可以主动停手：

```python
from langgraph_rs.runtime import get_runtime

def node(state):
    ...
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}
```
