# 流式观察一次运行

<p class="subtitle">同一次运行，用 values、updates、custom 数据块观察。</p>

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

## 这张图与它的流

```mermaid
flowchart LR
    start(["START"]) --> step["step<br/>写入状态"]
    step --> custom["custom<br/>进度事件"]
    custom --> finish(["END"])
    step -.->|values、updates| consumer["消费方"]
    custom -.->|custom| consumer
```

## 示例说明

- `updates` 每个节点一块：只有它返回的写入。
- `values` 是每个 super-step 之后的完整状态，从输入开始。
- `custom` 与 `messages` 覆盖状态表达不了的东西：临时事件与模型 token。

## 变体

传一组模式（`stream_mode=["updates", "values"]`）就能同时拿到两条车道，输出是 `(mode, payload)` 对。
`stream_mode="tasks"` 会补上每个节点的调度细节。

## 下一步

- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
- [并行与 Send](parallelism-and-send.md) — 一个 super-step 里跑两个节点，然后按元素扇出任务
- [记忆与 store](memory-store.md) — 活得比线程更久的事实
