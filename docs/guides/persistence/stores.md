# Stores

<p class="subtitle">Cross-thread key/value memory with namespaces and search.</p>

A checkpointer keeps the state of one thread; a **store** keeps data across threads and runs —
profiles, caches, learned facts. Stores are namespaced key/value documents with optional filtering,
ranking and TTL, and every graph can read one from inside a node.

The unit of a store is a pair: a namespace tuple and a key. The namespace names the owner —
`("users", "ada")`, `("docs", "42")` — and the key names the document under it, so search can walk a
whole subtree without a separate index.

## Namespaces are a tree

A namespace is a tuple of strings; search walks a prefix of that tree, so values can be scoped to a
user, a document, or any dimension the application names.

<figure class="dg">
--8<-- "snippets/diagrams/store-tree.svg"
<figcaption><strong>Figure 1.</strong> Keys live under a namespace tuple; a prefix search returns the whole subtree, and <code>list_namespaces</code> enumerates the namespaces themselves.</figcaption>
</figure>

Two namespaces are shown with two keys each. `search(("users",))` returns every item under both
`("users", "ada")` and any other `users` namespace, while `search(("users", "ada"))` narrows to one.
The prefix is matched segment by segment, so `("users",)` never matches `("users_archive",)`.

## Writing and reading

`put` writes a document, `get` reads one back as an `Item`, and `delete` removes it. A missing key
returns `None` rather than raising.

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "ada"), "preferences", {"language": "en", "tone": "brief"})

item = store.get(("users", "ada"), "preferences")
print(item.key, item.value)            # preferences {'language': 'en', 'tone': 'brief'}
print(item.namespace)                  # ('users', 'ada')
print(item.score)                      # None — no index was queried

store.delete(("users", "ada"), "preferences")
print(store.get(("users", "ada"), "preferences"))   # None
```

An `Item` carries `namespace`, `key`, `value`, `created_at`, `updated_at` and `score`. Both timestamps
are stamped by the backend on every write, so they describe the stored row rather than the original
insertion; the Python API returns timezone-aware datetimes and the Rust `StoreItem` carries millisecond
timestamps.

Writing the same key twice replaces the value. There is no partial update: the value is a whole JSON
document, so read, modify and write it back.

## Searching and listing

`search` filters by prefix, then applies an optional filter, a limit and an offset. `list_namespaces`
answers the other question: which namespaces exist under a prefix.

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "ada"), "name", {"first": "Ada"})
store.put(("users", "grace"), "name", {"first": "Grace"})
store.put(("users", "ada"), "role", {"title": "engineer"})
store.put(("docs", "42"), "summary", {"text": "a summary"})

print(sorted(item.key for item in store.search(("users",))))       # ['name', 'name', 'role']
print([item.namespace for item in store.search(("users", "ada"))])
# [('users', 'ada'), ('users', 'ada')]

print([item.value for item in store.search(("users", "ada"), filter={"title": "engineer"})])
# [{'title': 'engineer'}]

print([tuple(ns) for ns in store.list_namespaces(prefix=("users",))])
# [('users', 'ada'), ('users', 'grace')]

print([item.key for item in store.search(("users",), limit=1, offset=1)])   # ['role']
```

The filter is a map of field equality tests against the value's top-level keys. The Rust
`SearchOptions` also supports comparison operators — `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte` — and
returns `Unsupported operator: {op}` for anything else.

`list_namespaces` accepts `prefix`, `suffix` and `max_depth`, which is how a UI enumerates users
without knowing the ids in advance. Results are sorted, so paging over them is stable.

## Vector search

An indexed store ranks hits by similarity instead of returning them in insertion order. The index
needs an embedder, a dimension count, and the fields whose text is embedded.

<figure class="dg">
--8<-- "snippets/diagrams/store-vector.svg"
<figcaption><strong>Figure 2.</strong> Writes embed the indexed fields; a query is embedded the same way and the hits come back ranked by score.</figcaption>
</figure>

```python
import langgraph_rs as lg

class TinyEmbedder:
    """Two dimensions: text length and a constant."""

    def embed_documents(self, texts):
        return [[float(len(text)), 1.0] for text in texts]

    def embed_query(self, text):
        return [float(len(text)), 1.0]

store = lg.InMemoryStore(index={"dims": 2, "embed": TinyEmbedder(), "fields": ["text"]})
store.put(("docs",), "d1", {"text": "a"})
store.put(("docs",), "d2", {"text": "bbbb"})

for hit in store.search(("docs",), query="abc"):
    print(hit.key, round(hit.score, 3))     # d2 0.997, then d1 0.894
```

!!! note "The only bundled embedder is the Python one"
    `PyEmbedder` ships behind the `python` feature. A pure-Rust program implements the `Embedder`
    trait itself — `embed_documents(Vec<String>)` and `embed_query(&str)` — and passes it to
    `IndexConfig`, because the crate has no native embedding model.

Without an index, a `query` is accepted and ignored: every item comes back with `score=None`. That
keeps a search call portable when indexing is optional, but it is not a ranked result.

Indexed fields are named explicitly, and only those fields are embedded. A document that changes an
indexed field must be written again for the vector to follow the new text.

## Using the store from a node

The store reaches a node through the runtime object, so no global state is involved. A node declares
a second parameter and reads `runtime.store`.

```python
import langgraph_rs as lg

def remember(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    item = runtime.store.get(("users",), state["user"])
    return {"name": item.value["name"]}

graph = lg.StateGraph({"user": "last_value", "name": "last_value"})
graph.add_node("remember", remember)
graph.add_edge(lg.START, "remember")
graph.add_edge("remember", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"user": "ada", "name": None}))    # {'user': 'ada', 'name': 'ada'}
```

Helpers that are not node parameters can call `langgraph_rs.config.get_store()`. Inside a run it
returns a bridge to the same store; outside a run it raises
`RuntimeError: Called get_config outside of a runnable context`, matching LangGraph.

A store can be attached in three places: `compile(store=…)` for the graph default,
`RunConfig::with_store` for one run on the Rust side, and `StateGraph::with_store` for the builder.
The run-level store wins over the compiled one.

## Choosing a backend

| Backend | Storage | Feature | Choose when |
|---|---|---|---|
| `InMemoryStore` | Process memory | none | Tests, notebooks, per-process caches |
| `SqliteStore` | One file | `sqlite` | One host, survives restarts, no server |
| `RedisStore` | Redis keys | `redis` | Several processes share a fast store |
| `PostgresStore` | One table | `postgres` | Several processes, SQL access to the rows |

Every method has an `a`-prefixed twin (`aput`, `aget`, `asearch`, `adelete`, `alist_namespaces`,
`abatch`) for async nodes; the synchronous methods also work inside an async node, at the cost of
blocking the worker.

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

## From Rust

`InMemoryStore`, `SqliteStore`, `RedisStore` and `PostgresStore` implement the `BaseStore` port, so a
node receives `Arc<dyn BaseStore>` and calls the same four methods with a namespace slice.

```rust
// excerpt: examples/store/native_demo.rs
use langgraph_rs::{BaseStore, InMemoryStore};
use serde_json::{Value, json};

fn namespace(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

let store = InMemoryStore::new();
let users_1 = namespace(&["users", "1"]);
store
    .put(&users_1, "name", json!({"first": "Ada", "last": "Lovelace"}))
    .expect("put");
let read = store.get(&users_1, "name").expect("get");
let users = store.search(&namespace(&["users"]), None, None).expect("search");
```

`search` takes `(namespace_prefix, query: Option<&str>, limit: Option<usize>)` in its simplest form;
`search_with` takes a full `SearchOptions` with filter, limit and offset, and `list_namespaces` takes
`NamespaceOptions`. All of them return `StoreItem` values, and `item.is_expired()` reports whether a
TTL has elapsed. `put_with_ttl` defaults to ignoring the TTL, so a backend that does not implement
expiry accepts the call without promising anything.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| A search returns nothing under a known prefix | The namespace is a tuple, not a dotted string | Pass `("users", "ada")`, not `"users.ada"` |
| `get` returns `None` after a write | The key or one namespace segment differs | Read back with the exact tuple used for the write |
| The document is stale | The value was mutated after `put` | Write the whole document again |
| `score` is `None` | No index is configured | Build the store with `index=…` |
| `NotImplementedError` for TTL | `InMemoryStore` does not support per-item TTL | Use a backend with TTL, or `ttl=None` |
| A node sees no store | `compile(store=…)` was omitted | Configure the store where the graph is compiled |
| `get_store()` raises outside a run | The helper only exists inside a node | Pass the store into the caller instead |

## Next steps

- [Memory](../memory.md) — Short-term thread memory versus long-term store memory
- [Time travel](../time-travel.md) — Inspect a thread's history, replay from a checkpoint, or fork it
- [Streaming](../streaming.md) — Stream state updates, custom events, model tokens and tool calls
