# 持久化

<p class="subtitle">线程用 checkpoint，跨线程数据用 store。</p>

持久化有两层：**checkpointer** 保存一个线程的状态，让运行可以恢复或查询；**store** 保存跨线程的应用
数据。编译时可以只配一个，也可以两个都配。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),   # 线程内状态
    store=lg.InMemoryStore(),          # 跨线程数据
)
```

| 层 | 保存什么 | 页面 |
|---|---|---|
| Checkpointer | 一个线程的图状态，逐 super-step | [Checkpointers](checkpointers.md) |
| Store | 跨线程共享的键值文档 | [Stores](stores.md) |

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

## 下一步

- [Checkpointers](checkpointers.md) —— 线程、`get_state`、持久化强度与 LangGraph 互通。
- [Stores](stores.md) —— 跨线程记忆。
- [时间旅行](../time-travel.md) —— 从检查点重放与分叉。
