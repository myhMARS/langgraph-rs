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

## 这张图

```mermaid
flowchart LR
    start(["START"]) --> draft["起草回复"]
    draft --> approve["审批<br/>interrupt 询问调用方"]
    approve -->|"Command resume yes"| publish["发布"]
    approve -->|"Command resume no"| stop(["END"])
    publish --> stop
```

## 示例说明

- `interrupt()` 把载荷放进 `__interrupt__` 交给调用方。
- 运行暂停，线程保留它的检查点。
- `Command(resume=...)` 让 `interrupt()` 返回那个值 —— 节点会从头重跑。

## 变体

换一个值恢复，状态记录的就是新值。因为节点会重放，副作用要保持幂等：在 `interrupt()` 之前自增的计数器
会被自增两次。

## 下一步

- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
