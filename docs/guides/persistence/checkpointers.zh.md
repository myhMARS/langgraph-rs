# Checkpointers

<p class="subtitle">保存、查看并恢复一个线程的状态。</p>

checkpointer 让一次运行变得可查询、可恢复、可回溯。每个产生了检查点的 super-step 都属于某个线程，
线程由 `thread_id` 寻址。

## 一个检查点里有什么

一个检查点对应一个 super-step：通道值、仍未执行的任务，以及把它与父检查点串起来的元数据。

```mermaid
flowchart TB
    cp["检查点<br/>step n"] --> values["通道值<br/>这一步之后的状态"]
    cp --> next["next<br/>仍待执行的任务"]
    cp --> meta["metadata<br/>source、step、parents、run_id"]
    cp --> writes["writes<br/>各节点写入了什么"]
    cp -.->|parent_id| parent["检查点<br/>step n-1"]
```

`get_state` 读最新的一个；`get_state_history` 沿 `parent_id` 回溯整条链。

## 线程

每次持久化运行都属于一个 `thread_id`：同一个 id 继续该线程，新 id 开新线程。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "t1"}}
compiled.invoke({"value": 0}, config)
compiled.invoke({"value": 100}, config)       # 继续同一线程：步数继续增长

steps = [row.metadata["step"] for row in compiled.get_state_history(config)]
print(steps)                                   # 例如 [3, 2, 1, 0, -1]
```

## 读取状态

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "read"}}
compiled.invoke({"value": 0}, config)

snapshot = compiled.get_state(config)
print(snapshot.values)                  # {'value': 1}
print(snapshot.next)                    # ()  —— 运行已结束
print(snapshot.metadata["step"])        # 0
print(snapshot.config["configurable"]["checkpoint_id"])
print(snapshot.tasks)                   # 没有待执行任务时为 []
print(snapshot.interrupts)              # 未暂停时为 ()
```

## 历史与时间旅行

每个检查点都可寻址，因此线程可以被查看、重放或分叉 —— 见[时间旅行](../time-travel.md)里的
`get_state_history`、重放与分叉。

## 编辑状态

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "edit"}}
compiled.invoke({"value": 0}, config)

compiled.update_state(config, {"value": 42}, as_node="inc")
print(compiled.get_state(config).values)        # {'value': 42}
```

`as_node` 记录"是哪个节点产生的这次更新"，它决定下一步。不传时由引擎推断。

## 持久化强度

`invoke(..., durability="sync" | "async" | "exit")` 控制何时写检查点：

- `"sync"` —— 每个 superstep 都写（默认，也是暂停/恢复能工作的前提）；
- `"async"` —— 后台写；崩溃可能丢最新一步；
- `"exit"` —— 只在运行结束时写，中途无法暂停/恢复。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "durable"}}

print(compiled.invoke({"value": 0}, config, durability="sync"))   # {'value': 1}
print(len(list(compiled.get_state_history(config))))              # 3 行：输入、步骤、写入
```

## 与 LangGraph 互通

- `export_checkpoint` / `import_checkpoint` 以 JSON 搬运检查点；
- 启用 `msgpack` feature 后，`export_checkpoint_msgpack` / `import_checkpoint_msgpack` 产出与
  LangGraph 兼容的字节；
- `LangGraphSqliteReader` 能读取 LangGraph 的 SQLite 表并重建待执行任务/中断，因此被中断的
  LangGraph 线程可以导入并恢复；`LangGraphSqliteSaver` 按 LangGraph 的表结构写入。

## 下一步

- [Stores](stores.md) — 带命名空间与搜索的跨线程键值记忆
- [容错](../fault-tolerance.md) — 节点失败时的重试、超时与错误处理
- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
