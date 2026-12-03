# 持久化与检查点

检查点让一次运行变得可查询、可恢复、可回溯。没有检查点时图是无状态的：`interrupt()` 无处暂停，
`get_state` 也没东西可读。

## 选择 saver

| Saver | 存储位置 | 说明 |
|---|---|---|
| `InMemorySaver` | 进程内存 | 测试与演示；进程退出即消失 |
| `SqliteSaver(path)` | 单个文件 | `SqliteSaver.from_conn_string(path)` 可作上下文管理器 |
| `RedisSaver(url)` | Redis | 跨进程共享；异步图用 `AsyncRedisSaver` |
| `PostgresSaver(url)` | Postgres | 跨进程共享；异步图用 `AsyncPostgresSaver` |

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

compiled = graph.compile(checkpointer=lg.InMemorySaver())
print(compiled.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))   # {'value': 1}
```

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

每个检查点都可寻址，因此线程可以被查看、重放或分叉 —— 见[时间旅行](time-travel.md)里的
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

- [中断与恢复](interrupts.md) —— 暂停的检查点长什么样。
- [时间旅行](time-travel.md) —— 历史、重放与分叉。
- [示例 §6](../examples/index.md) —— 历史片段。