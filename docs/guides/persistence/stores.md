# Stores

<p class="subtitle">Cross-thread key/value memory with namespaces and search.</p>

A checkpointer keeps the state of one thread; a **store** keeps data across threads and runs —
profiles, caches, learned facts. Stores are namespaced key/value documents with optional filtering.

## Namespaces are a tree

A store key is a namespace tuple plus a key. Search walks a prefix of that tree, so values can be
scoped to a user, a document, or anything else the application names.

```mermaid
flowchart TB
    root["store"] --> user["user:ada"]
    root --> doc["doc:42"]
    user --> pref["preferences"]
    user --> hist["history"]
    doc --> summary["summary"]
    doc --> chunks["chunks"]
    search["search prefix user:ada"] -.-> user
```

A namespace is a tuple, so a prefix search returns everything under it without a separate index.

## Configure a store

```python
import langgraph_rs as lg

graph = lg.StateGraph({"name": "last_value"})
graph.add_node("n", lambda state: {"name": "ada"})
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),
    store=lg.InMemoryStore(),          # or SqliteStore(path) / RedisStore(url) / PostgresStore(url)
)
print(app.invoke({"name": None}, {"configurable": {"thread_id": "s"}}))   # {'name': 'ada'}
```

## Read and write inside a node

The store arrives on `runtime`, so nothing has to be global:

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

`from langgraph_rs.config import get_store` returns the same object for code that is not a node
parameter (and `None` when no store is configured).

## Namespaces and search

A namespace is a tuple; `search` walks the prefix and returns `Item(namespace, key, value, …)`.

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

`search` accepts `filter=` (a predicate dict), `limit=` and `offset=` for paging.

## Backends

| Store | Notes |
|---|---|
| `InMemoryStore` | Process-local; supports ttl and `index=` |
| `SqliteStore` | One file |
| `RedisStore` | Shared, key-per-namespace |
| `PostgresStore` | Shared, one table |

## From Rust

`InMemoryStore`, `SqliteStore`, `RedisStore`, `PostgresStore` implement the `BaseStore` port; a node gets
it with `current_runtime().store`, or `get_store()` outside a node.

## Listing namespaces

`search(prefix)` walks a subtree and `list_namespaces` enumerates the namespaces themselves, which is
useful when the user ids are not known up front:

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "u1"), "profile", {"name": "Ada"})
store.put(("users", "u2"), "profile", {"name": "Grace"})

print([tuple(ns) for ns in store.list_namespaces(prefix=("users",))])
# [('users', 'u1'), ('users', 'u2')]
```

## Async

Every method has an `a`-prefixed twin (`aput`, `aget`, `asearch`, `adelete`, `alist_namespaces`,
`abatch`) for use inside async nodes:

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

## Next steps

- [Memory](../memory.md) — Short-term thread memory versus long-term store memory
- [Time travel](../time-travel.md) — Inspect a thread's history, replay from a checkpoint, or fork it
- [Fault tolerance](../fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
