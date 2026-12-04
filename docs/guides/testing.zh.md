# 测试

<p class="subtitle">测试节点、整图、检查点、中断与失败路径。</p>

图就是普通代码：节点是函数，`invoke` 是确定性的，checkpointer 跑在内存里。因此大部分内容不需要服务器、
模型或文件就能测。

## 三个值得测的层次

图可以在三个层次上测试，越便宜的那层能抓到大多数错误。

```mermaid
flowchart LR
    unit["节点当函数<br/>不需要图"] --> end_to_end["整图端到端<br/>invoke 是确定性的"]
    end_to_end --> persisted["需要 checkpointer 的行为<br/>暂停、恢复、历史"]
    unit --> fast["很快，无 I/O"]
    end_to_end --> medium["几秒，全在内存"]
    persisted --> slow["需要线程 id<br/>仍在内存"]
```

## 把节点当函数测

节点是状态的纯函数，直接调用即可，不需要图。

```python
import langgraph_rs as lg

def increment(state):
    return {"count": state["count"] + 1}

print(increment({"count": 1}))       # {'count': 2}
```

来自模型或工具的数据应作为值传入，节点才是其输入的函数。

## 端到端测整张图

`invoke` 是确定性的：同样的输入得到同样的输出，第二次调用从同样的状态开始。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"count": 0}))      # {'count': 1}
print(app.invoke({"count": 0}))      # {'count': 1}
```

## 测需要 checkpointer 的行为

`InMemorySaver` 把线程保存在内存里，测试可以暂停、检查、恢复，完全不碰磁盘。每个测试用一个新的
thread id。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-approval"}}

paused = app.invoke({"answer": None}, config)
assert sorted(paused) == ["__interrupt__", "answer"]
assert paused["__interrupt__"][0].value == "approve?"

assert app.invoke(lg.Command(resume="yes"), config) == {"answer": "yes"}
```

三个断言覆盖了暂停、载荷与恢复。同样的写法可以检查 checkpointer 记录的条数是否符合预期：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-history"}}
app.invoke({"count": 0}, config)
print(len(list(app.get_state_history(config))))     # 3
```

## 测异步节点

`async def` 节点由 `ainvoke` 负责 await；在同步测试里用 `asyncio.run` 驱动即可。

```python
import asyncio
import langgraph_rs as lg

async def bump(state):
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("bump", bump)
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

print(asyncio.run(graph.compile().ainvoke({"value": 0})))     # {'value': 1}
```

## 测失败路径

错误也是契约的一部分，而且就是普通异常：断言类型与消息。

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"n": 0})
except InvalidUpdateError as error:
    print("conflicting writes")      # 两个写入者，没有 reducer
```

## 让测试里的图保持确定性

- 用返回固定消息的函数替换模型调用。
- 用普通函数替换工具；`ToolNode` 接受任何可调用对象。
- 每个测试用不同的 `thread_id`，共享的 saver 才不会在测试之间泄漏状态。
- 用 `interrupt()` 代替 sleep：它在确定的点暂停，而不是等一段时间。

## 下一步

- [向前兼容](backward-compatibility.md) — 在不打断暂停线程的前提下上线新的图版本
- [前端集成](frontend.md) — 用户界面订阅的流模式
- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
