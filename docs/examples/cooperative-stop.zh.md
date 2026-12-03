# 提前停止运行

<p class="subtitle">在 super-step 边界停下，保留已完成的工作。</p>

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

## 下一步

- [示例概览](index.md) —— 其他示例。
