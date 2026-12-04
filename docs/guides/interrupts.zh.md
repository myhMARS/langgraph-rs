# 中断

<p class="subtitle">在节点内部暂停、查看状态、带着答案继续。</p>

`interrupt()` 让运行暂停，并把一个值交给调用方；恢复时传回的值就是 `interrupt()` 的返回值 —— 节点随后
**从头继续**，重放自己的写入。

## 暂停与恢复的往返

`interrupt()` 在节点内抛起；引擎写下检查点、把载荷交回调用方，等 `Command` 带来答案后从原处继续。

```mermaid
sequenceDiagram
    participant Caller as 调用方
    participant Engine as 引擎
    participant Node as 节点
    Caller->>Engine: invoke 输入
    Engine->>Node: 执行 ask
    Node-->>Engine: interrupt 审批
    Engine->>Engine: 写检查点并标记暂停
    Engine-->>Caller: 返回中断载荷
    Caller->>Engine: invoke Command resume yes
    Engine->>Node: 带着 yes 恢复 ask
    Node-->>Engine: 返回节点写入
    Engine-->>Caller: 最终状态
```

没有 checkpointer 时暂停仍会发生，但恢复会报错：没有可以继续的位置。

## 前提

- 图必须**带检查点**编译。
- 每次运行都要有 `thread_id`，暂停状态就存在这里。

## 单次中断

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

内部发生了什么：

1. 节点调用 `interrupt(value)`，登记一个待处理中断并中止该 superstep；
2. 引擎写入"暂停"检查点（`next` 指向被中断的节点）后返回；
3. `Command(resume=…)` 恢复：节点重新执行，这一次 `interrupt()` 返回 `"yes"`。

因为节点会从头重跑，**中断之前的副作用必须幂等**（或者用上一步写进状态的标记来防重）。

## 一个节点里多次中断

每次 `interrupt()` 暂停一次，恢复值按调用顺序消费。

```python
import langgraph_rs as lg

def ask_twice(state):
    first = lg.interrupt("first?")
    second = lg.interrupt("second?")
    return {"log": [first, second]}

graph = lg.StateGraph({"log": "append"})
graph.add_node("n", ask_twice)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "two"}}

app.invoke({"log": []}, config)                  # 停在 "first?"
app.invoke(lg.Command(resume="A"), config)       # 停在 "second?"
print(app.invoke(lg.Command(resume="B"), config))# {'log': ['A', 'B']}
```

## 带更新地恢复

`Command` 可以同时携带状态补丁与恢复值：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value", "note": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "update"}}

app.invoke({"answer": None, "note": None}, config)          # 暂停
print(app.invoke(lg.Command(update={"note": "edited"}, resume="yes"), config))
# {'answer': 'yes', 'note': 'edited'}
```

## 子图中的中断

子图里抛出的中断会传播到父图：父图的 `next` 指向子图节点，用 `Command(resume=…)` 恢复父图即可流入子图。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)             # 暂停
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

## 查看暂停状态

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "inspect"}}
app.invoke({"answer": None}, config)

snapshot = app.get_state(config)
print(snapshot.next)       # ('ask',) —— 恢复时会跑什么
print(snapshot.interrupts) # 待处理的 Interrupt 对象
print(snapshot.values)     # 暂停时的状态
```

`snapshot.tasks` 列出暂停所在 superstep 的任务，包括中断前已完成的兄弟节点，按声明顺序排列。

## 静态断点

`compile(interrupt_before=[...])` / `interrupt_after=[...]` 不需要调用 `interrupt()`：运行会在这些节点
前后停下，中断payload为空。

## 暂停的流式表现

`subgraphs=True` 时一次暂停会发出两块：内层命名空间一块、父级一块。`stream_mode="values"` 下中断被附在
值块上。

## 下一步

- [前端集成](frontend.md) — 用户界面订阅的流模式
- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层接入 Studio 与对话界面
- [应用结构](application-structure.md) — 托管一张图的项目该怎么分层
