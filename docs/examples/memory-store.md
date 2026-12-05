# Memory and stores

<p class="subtitle">Facts that outlive the thread.</p>

A store is a namespaced key-value space attached to the compiled graph rather than to a thread.
Checkpoints remember one run; a store remembers facts that several runs, threads or graphs have to
share — a user profile, a cache of documents, the output of an expensive lookup. The two live side by
side: a graph can carry a checkpointer and a store at the same time.

## The problem

Two runs, two threads, one fact. The first run writes a profile under a namespace, the second run — on
a different thread, which would otherwise start blank — reads it back. If the value were checkpoint
state, the second thread could not see it.

<figure class="dg">
--8<-- "snippets/diagrams/ex-store-namespaces.svg"
<figcaption><strong>Figure 1.</strong> A node writes a key through <code>runtime.store</code>, a second node reads it back, and the store belongs to the compiled graph, so any thread that runs the graph sees the same entries.</figcaption>
</figure>

A node reaches the store through the runtime argument it receives: `runtime.store` is the object the
graph was compiled with, or `None` when no store was configured. The same object is available from
`langgraph_rs.config.get_store()` inside a node, which is the helper LangGraph code tends to use.

## The program

```python
import langgraph_rs as lg

store = lg.InMemoryStore()


def remember(state, runtime):
    runtime.store.put(("profile",), "name", {"value": state["name"]})
    return {}


def recall(state, runtime):
    found = runtime.store.get(("profile",), "name")
    return {"seen": found.value["value"] if found else "missing"}


writer_graph = lg.StateGraph({"name": "last_value"})
writer_graph.add_node("remember", remember)
writer_graph.add_edge(lg.START, "remember")
writer_graph.add_edge("remember", lg.END)

reader_graph = lg.StateGraph({"seen": "last_value"})
reader_graph.add_node("recall", recall)
reader_graph.add_edge(lg.START, "recall")
reader_graph.add_edge("recall", lg.END)

writer = writer_graph.compile(store=store)
reader = reader_graph.compile(store=store)

print(writer.invoke({"name": "ada"}, thread_id="a"))
print(reader.invoke({"seen": ""}, thread_id="b"))
print(reader.invoke({"seen": ""}, thread_id="c"))
```

```text
{'name': 'ada'}
{'seen': 'ada'}
{'seen': 'ada'}
```

The writer returns no writes, so its result is the state it was given. The two reader runs use
different threads and still return `ada`, because neither thread carries the value: the store does.
Compiling two separate graphs with one `store` object is what makes them share it.

## The store API

Five operations cover the interface: `put`, `get`, `delete`, `search` and the namespace listing.

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "1"), "name", {"first": "Ada"})
store.put(("users", "2"), "name", {"first": "Grace"})

print(store.get(("users", "1"), "name").value)
print(sorted(f"{'/'.join(item.namespace)}:{item.key}" for item in store.search(("users",))))
print(sorted("/".join(namespace) for namespace in store.list_namespaces()))
```

```text
{'first': 'Ada'}
['users/1:name', 'users/2:name']
['users/1', 'users/2']
```

`get` returns an item with `namespace`, `key`, `value` and timestamps, or `None` when the key is
absent. `search` takes a namespace prefix, so `("users",)` lists both users while `("users", "1")`
lists one. A namespace is a tuple of strings; a plain string is accepted and read as a one-segment
namespace.

## The same graph in Rust

The native side uses the `BaseStore` trait, whose methods take a namespace slice and a key.

```rust
// examples/store/native_demo.rs — the same operations through the BaseStore trait.
// `namespace(&["users", "1"])` is a helper in the same file that builds a Vec<String>.
use langgraph_rs::{BaseStore, InMemoryStore};
use serde_json::{Value, json};

let users_1 = namespace(&["users", "1"]);

store
    .put(&users_1, "name", json!({"first": "Ada", "last": "Lovelace"}))
    .expect("put");

let read = store.get(&users_1, "name").expect("get");
let users = store
    .search(&namespace(&["users"]), None, None)
    .expect("search");
```

`search` takes a query and a limit as the last two arguments, which is where the native API differs
from the Python binding that defaults them. Inside a node, `langgraph_rs::get_store()` returns the same
`Arc<dyn BaseStore>` the graph was compiled with.

## Why it works

| Operation | Signature (Python) | Notes |
|---|---|---|
| `put` | `put(namespace, key, value)` | Overwrites a key with the same namespace and name |
| `get` | `get(namespace, key)` | Returns an item or `None` |
| `delete` | `delete(namespace, key)` | Removes one entry |
| `search` | `search(namespace_prefix, query=None, limit=None)` | Lists entries under a prefix |
| `list_namespaces` | `list_namespaces()` | Lists the namespaces that hold at least one entry |

1. `compile(store=store)` hands the store to the compiled graph, not to a thread.
2. The writer node calls `runtime.store.put`, which writes one entry under `("profile",)`.
3. The reader graph is compiled with the same object, so `get` finds the entry on the first reader
   thread as well as the second.
4. Because the store persists per graph rather than per thread, the value survives both reader runs
   without a checkpointer anywhere in the program.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| Reading `runtime.store` without attaching a store | It is `None`, so the attribute access fails | Compile with `store=…` or `CompileOptions`/`RunConfig` on the native side |
| Expecting a store entry in the next thread's state | Store reads are not merged into the state unless a node writes them | Return the value as a write, as `recall` does |
| Searching with the full namespace for a subtree | `search(("users", "1"))` lists that user only | Search with the prefix that covers the subtree |
| Assuming a per-run store | The store is attached to the compiled graph | Share one store object between graphs that must agree |
| Using the store for run-scoped data | Entries outlive the run and the thread | Use channels for state, the store for facts |

## Next steps

- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
- [Async nodes](async-nodes.md) — Awaiting nodes and concurrent super-steps
