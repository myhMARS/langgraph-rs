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

## 两种记忆

checkpointer 保存单个线程跨 super-step 的状态；store 保存多个线程都能读、按命名空间索引的值。

```mermaid
flowchart TB
    subgraph threads["线程（checkpointer）"]
        t1["线程 t1<br/>step 1..n"]
        t2["线程 t2<br/>step 1..n"]
    end
    subgraph store["store（命名空间）"]
        ns1["user:ada<br/>偏好"]
        ns2["doc:42<br/>摘要"]
    end
    t1 -.->|读取| ns1
    t2 -.->|读取| ns1
    t1 -.->|写入| ns2
```

## 选择 saver

| Saver | 存储位置 | 说明 |
|---|---|---|
| `InMemorySaver` | 进程内存 | 测试与演示；进程退出即消失 |
| `SqliteSaver(path)` | 单个文件 | `SqliteSaver.from_conn_string(path)` 可作上下文管理器，退出时关闭连接 |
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

## 检查点里有什么

三样东西一起落盘：**通道值**（图状态）、**待执行任务**（下一个 super-step 要跑什么）与**元数据**
（step、source、parents、时间戳）。恢复就是加载值、执行待执行任务 —— 所以检查点是对"运行停在哪"的完整描述。

对从未运行过的线程调用 `get_state` 返回空快照，而不是报错：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

snapshot = app.get_state({"configurable": {"thread_id": "never-used"}})
print(snapshot.values, snapshot.next)      # {} ()
```

## 线程之间彼此独立

`thread_id` 是持久化的单位：同一个 id 接着跑，换一个 id 从头开始。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

first = {"configurable": {"thread_id": "t1"}}
second = {"configurable": {"thread_id": "t2"}}
app.invoke({"v": 0}, first)
app.invoke({"v": 100}, second)
print(app.get_state(first).values, app.get_state(second).values)   # {'v': 1} {'v': 101}
```

## 没有 checkpointer 就无法恢复

没有 checkpointer 的运行**可以暂停** —— `interrupt()` 照样把载荷交出来 —— 但没有可回来的地方，所以
`Command(resume=...)` 会直接拒绝启动：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # 不配 checkpointer
print(app.invoke({"answer": None}))                    # 暂停，返回 __interrupt__

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

## 怎么选

| 你需要 | 用哪一层 |
|---|---|
| 崩溃后恢复运行 | Checkpointer |
| 展示进度、查看历史、分叉 | Checkpointer |
| 跨线程共享的事实 | Store |
| 都不需要（纯函数） | 都不用 —— 两个都不配编译即可 |

## 下一步

- [Checkpointers](checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](stores.md) — 带命名空间与搜索的跨线程键值记忆
- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
