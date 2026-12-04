# 协作式停止

<p class="subtitle">在 super-step 边界停手，保留已完成的工作。</p>

节点会跑到结束 —— 无法在执行中途打断。因此"停止"是**协作式**的：引擎在下一个 superstep 边界停手，
保留已经提交的内容，线程仍可继续。

## 在边界停下，而不是在节点中间

drain 让正在执行的 super-step 跑完、提交，然后在调度下一步之前停下；abort 则丢弃进行中的这一步。

```mermaid
flowchart LR
    running["super-step 执行中"] --> request{"请求了停手吗"}
    request -- 是 --> finish["跑完当前这一步"]
    finish --> commit["提交检查点"]
    commit --> stop["停下并保留 next"]
    request -- 否 --> next["调度下一步"]
    running -.->|abort| discard["丢弃进行中的这一步"]
```

## 请求停手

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
print(snapshot.next)                     # ('__start__',) / ('b',) / () —— 停在哪里
print(app.invoke(None, config))          # 续跑到底：{'value': 2}
```

`request_drain` 可以在任意线程调用，原因随异常带出（`exc.reason`）。

## 在节点内部停手

```python
from langgraph_rs.runtime import get_runtime
from langgraph_rs.errors import GraphDrained
import langgraph_rs as lg

def node(state):
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", node)
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

control = lg.RunControl()
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "node-stop"}}
try:
    app.invoke({"value": 0}, config, control=control)
except GraphDrained as exc:
    print("drained:", exc.reason)            # drained: shutdown
print(app.get_state(config).values)          # {'value': 1} —— "b" 没有执行
```

## 放弃迭代

丢弃一个流同样等于请求停手：`close()`（或 `aclose()`、`astream` 里的 `break`）会让运行在下一个边界停下，
而不是在后台继续跑。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stream-stop"}}

stream = app.stream({"value": 0}, config)
next(iter(stream))
stream.close()          # 工作线程在下一个 superstep 边界停手
print(app.get_state(config).next)
```

## 停手时保留什么

| 情况 | 结果 |
|---|---|
| 第一个 superstep 之前停手 | 写入 `source="input"` 检查点，`next == ('__start__',)`，抛 `GraphDrained` |
| 两个 superstep 之间停手 | 已提交的 superstep 保留，`next` 指向尚未开始的工作 |
| 节点执行中停手 | 该节点跑完、写入提交，运行在它之后停下 |

## 取消 await 不是一回事

对 `ainvoke` 调用 `task.cancel()` 会抛 `CancelledError` 并**丢弃**在飞的 superstep，恢复时该节点重跑 ——
这是 LangGraph 的行为，且有测试钉住。想要优雅停手请用 drain。

## Rust

```rust
// 节选：这里是 Rust API 的用法，可运行的完整示例见上面的 Python 版本
let control = RunControl::new();
let handle = std::thread::spawn({
    let control = control.clone();
    move || graph.invoke(&state, &config.with_control(control))
});
control.request_drain("user stop");
```

引擎返回的错误是 `Error::Drained { reason }`，Python 绑定把它映射成 `GraphDrained`。

## 下一步

- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
- [通道与 reducer](../examples/channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
