# 暂停等待人工输入

<p class="subtitle">暂停一次运行，再带着答案恢复。</p>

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

## 这个示例展示什么

- `interrupt()` 把载荷放进 `__interrupt__` 交给调用方。
- 运行暂停，线程保留它的检查点。
- `Command(resume=...)` 让 `interrupt()` 返回那个值 —— 节点会从头重跑。

## 试试看

换一个值恢复，状态记录的就是新值。因为节点会重放，副作用要保持幂等：在 `interrupt()` 之前自增的计数器
会被自增两次。

## 下一步

- [示例概览](index.md) —— 其他示例。
