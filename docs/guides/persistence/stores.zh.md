# Stores

<p class="subtitle">带命名空间与搜索的跨线程键值记忆。</p>

检查点保存的是**一个线程**的状态；store 保存的是跨线程、跨运行的数据 —— 用户画像、缓存、学到的事实。
store 是按命名空间组织的键值文档，支持过滤与分页。

## 命名空间是一棵树

store 的键是"命名空间元组 + key"。搜索会遍历这棵树的一个前缀，因此值可以按用户、按文档，或按应用定义的任何维度分组。

```mermaid
flowchart TB
    root["store"] --> user["user:ada"]
    root --> doc["doc:42"]
    user --> pref["preferences"]
    user --> hist["history"]
    doc --> summary["summary"]
    doc --> chunks["chunks"]
    search["按前缀搜索 user:ada"] -.-> user
```

命名空间是元组，所以前缀搜索能直接取回它下面的全部内容，不需要额外的索引。

## 配置 store

```python
import langgraph_rs as lg

graph = lg.StateGraph({"name": "last_value"})
graph.add_node("n", lambda state: {"name": "ada"})
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),
    store=lg.InMemoryStore(),          # 或 SqliteStore(path) / RedisStore(url) / PostgresStore(url)
)
print(app.invoke({"name": None}, {"configurable": {"thread_id": "s"}}))   # {'name': 'ada'}
```

## 在节点里读写

store 通过 `runtime` 传进来，不需要任何全局状态：

```python
import langgraph_rs as lg

def remember(state, runtime):
    runtime.store.put(("users",), "u1", {"name": "ada"})
    item = runtime.store.get(("users",), "u1")
    return {"name": item.value["name"]}

graph = lg.StateGraph({"name": "last_value"})
graph.add_node("n", remember)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"name": None}))          # {'name': 'ada'}
```

不在节点签名里的代码可以用 `from langgraph_rs.config import get_store` 取到同一个对象（未配置时返回
`None`）。

## 命名空间与搜索

命名空间是元组；`search` 遍历前缀并返回 `Item(namespace, key, value, …)`。

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("a", "b"), "k1", {"v": 1})
store.put(("a", "b"), "k2", {"v": 2})
store.put(("a", "c"), "k3", {"v": 3})

print(sorted(i.key for i in store.search(("a",))))       # ['k1', 'k2', 'k3']
print(sorted(i.key for i in store.search(("a", "b"))))   # ['k1', 'k2']
store.delete(("a", "b"), "k1")
print(store.get(("a", "b"), "k1"))                       # None
```

`search` 支持 `filter=`（谓词字典）、`limit=`、`offset=` 分页。

## 后端

| Store | 说明 |
|---|---|
| `InMemoryStore` | 进程内；支持 ttl 与 `index=` |
| `SqliteStore` | 单文件 |
| `RedisStore` | 共享，按命名空间分键 |
| `PostgresStore` | 共享，单表 |

## Rust 侧

`InMemoryStore`、`SqliteStore`、`RedisStore`、`PostgresStore` 实现 `BaseStore` 端口；节点里用
`current_runtime().store`，节点外可用 `get_store()`。

## 列出命名空间

`search(prefix)` 遍历子树，`list_namespaces` 枚举命名空间本身 —— 在用户 id 事先未知时很有用：

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "u1"), "profile", {"name": "Ada"})
store.put(("users", "u2"), "profile", {"name": "Grace"})

print([tuple(ns) for ns in store.list_namespaces(prefix=("users",))])
# [('users', 'u1'), ('users', 'u2')]
```

## 异步

每个方法都有一个 `a` 前缀的孪生方法（`aput`、`aget`、`asearch`、`adelete`、`alist_namespaces`、
`abatch`），供异步节点内使用：

```python
import asyncio
import langgraph_rs as lg

async def main():
    store = lg.InMemoryStore()
    await store.aput(("a",), "k", {"v": 1})
    item = await store.aget(("a",), "k")
    hits = await store.asearch(("a",))
    await store.adelete(("a",), "k")
    return item.value, [hit.key for hit in hits], store.get(("a",), "k")

print(asyncio.run(main()))       # ({'v': 1}, ['k'], None)
```

## 下一步

- [容错](../fault-tolerance.md) — 节点失败时的重试、超时与错误处理
- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
- [流式输出](../streaming.md) — 流式输出状态更新、自定义事件、模型 token 与工具调用
