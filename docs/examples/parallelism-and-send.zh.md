# 并行与 Send

<p class="subtitle">一个 super-step 里跑两个节点，然后按元素扇出任务。</p>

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

## 这张图

```mermaid
flowchart TB
    start(["START"]) --> dispatch["分发"]
    dispatch -->|"Send，块 A"| a["worker<br/>块 A"]
    dispatch -->|"Send，块 B"| b["worker<br/>块 B"]
    dispatch -->|"Send，块 C"| c["worker<br/>块 C"]
    a --> join["汇合<br/>append 合并结果"]
    b --> join
    c --> join
    join --> finish(["END"])
```

## 示例说明

- 路由器为每个元素返回一个 `Send`，扇出的宽度在运行时才确定。
- 三个 worker 在同一个 super-step 执行，写入通过 `append` 合并。
- 最终顺序来自 reducer，而不是 worker 的完成顺序。

## 变体

把 `append` 换成 `last_value`，三次写入就会撞车 —— 那会抛 `InvalidUpdateError`，而不是悄悄丢掉两次。
给每个 worker 不同的载荷，可以看到扇出把数据带到每个任务里。

## 下一步

- [记忆与 store](memory-store.md) — 活得比线程更久的事实
- [异步节点](async-nodes.md) — await 节点与并发的 super-step
- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
