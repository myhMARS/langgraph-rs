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

app = lg.StateGraph({"value": "last_value"})
# … 添加节点与边 …
compiled = app.compile(checkpointer=lg.InMemorySaver())
```

## 线程

每次持久化运行都属于一个 `thread_id`：同一个 id 继续该线程，新 id 开新线程。

```python
config = {"configurable": {"thread_id": "t1"}}
compiled.invoke({"value": 0}, config)
compiled.invoke({"value": 100}, config)       # 继续同一线程：步数继续增长
```

## 读取状态

```python
snapshot = compiled.get_state(config)
snapshot.values                 # 通道值
snapshot.next                   # 下一步会跑什么（结束后是 ()）
snapshot.metadata["step"]       # 产生该检查点的步数
snapshot.config                 # 含 checkpoint_id
snapshot.tasks                  # 待执行任务，含各自结果
snapshot.interrupts             # 暂停时的待处理中断
```

## 历史与时间旅行

`get_state_history` 按新→旧返回。可以用 `limit`、`before=`（检查点 id）或 metadata 过滤来翻页。

```python
rows = list(compiled.get_state_history(config))
print([(row.metadata["step"], row.values) for row in rows])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

rows = list(compiled.get_state_history(config, limit=2))
```

要从旧检查点分叉，把它的 id 传回去：

```python
row = next(r for r in compiled.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "t1", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(compiled.invoke({"value": 10}, fork))    # 新分支，历史保留两条
```

同一个 `checkpoint_id` 且**不带输入**调用，则是从该点重放而不是分叉。

## 编辑状态

```python
compiled.update_state(config, {"value": 42}, as_node="some_node")
```

`as_node` 记录"是哪个节点产生的这次更新"，它决定下一步。不传时由引擎推断。

## 持久化强度

`invoke(..., durability="sync" | "async" | "exit")` 控制何时写检查点：

- `"sync"` —— 每个 superstep 都写（默认，也是暂停/恢复能工作的前提）；
- `"async"` —— 后台写；崩溃可能丢最新一步；
- `"exit"` —— 只在运行结束时写，中途无法暂停/恢复。

## 与 LangGraph 互通

- `export_checkpoint` / `import_checkpoint` 以 JSON 搬运检查点；
- 启用 `msgpack` feature 后，`export_checkpoint_msgpack` / `import_checkpoint_msgpack` 产出与
  LangGraph 兼容的字节；
- `LangGraphSqliteReader` 能读取 LangGraph 的 SQLite 表并重建待执行任务/中断，因此被中断的
  LangGraph 线程可以导入并恢复；`LangGraphSqliteSaver` 按 LangGraph 的表结构写入。

## 另见

- [中断与恢复](interrupts.md) —— 暂停的检查点长什么样。
- [示例 §6](../examples/index.md) —— 历史与时间旅行片段。