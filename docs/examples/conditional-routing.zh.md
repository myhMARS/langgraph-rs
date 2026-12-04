# 条件路由

<p class="subtitle">把运行送进循环的路由器。</p>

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

## 这张图

```mermaid
flowchart LR
    start(["START"]) --> step["step<br/>count + 1"]
    step --> route{"count 还没到上限吗"}
    route -- 没到 --> step
    route -- 到了 --> finish(["END"])
```

## 示例说明

- 路由器读状态，返回节点名或 `END`。
- 这里循环走两个 super-step，因为第二次自增之后条件才翻转。
- `stop` 是一个真节点，所以运行以一条普通的 `END` 边结束。

## 变体

把阈值提到 `>= 5`，循环会跑更久；或者让路由器直接返回 `lg.END`，跳过 `stop` 节点。返回空列表结束运行；
返回 `None` 会抛 `ValueError`，与 LangGraph 一致。

## 下一步

- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
- [检查点与时间旅行](checkpoints-and-time-travel.md) — 重放一个线程，并从更早的步骤分叉
