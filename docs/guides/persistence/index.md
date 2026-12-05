# Persistence

<p class="subtitle">Checkpoints for a thread, stores for data that outlives it.</p>

Persistence has two layers with different lifetimes. A **checkpointer** saves the state of one
thread between super-steps, so a run can be inspected, resumed or rewound. A **store** saves
application data — profiles, learned facts, cached results — that many threads read. A graph compiles
with one, the other, or both.

The split matters because the layers answer different questions. "Where did this run stop?" belongs
to the checkpointer; "what does the system know about this user?" belongs to the store.

## The two layers

A checkpointer keeps a chain of checkpoints per thread; a store keeps namespaced key/value documents
that every thread shares.

<figure class="dg">
--8<-- "snippets/diagrams/persist-scope.svg"
<figcaption><strong>Figure 1.</strong> Two scopes: a checkpointer stores one chain per thread, while a store holds namespaced values that any thread reads.</figcaption>
</figure>

The left lane is private. Each `thread_id` owns a chain, and one thread never sees another thread's
checkpoints. The right lane is shared: a key lives under a namespace tuple such as
`("users", "ada")`, and any thread that knows the namespace can read or write it.

Retention is set per layer. `prune_thread` trims a chain to its last N checkpoints and `delete_thread`
removes a chain; a store key is removed with `delete`. A store item can also expire on its own when
the backend supports TTL.

## A thread is a chain of checkpoints

A checkpoint is the state of one thread after one super-step: the channel values, the tasks still
scheduled, and the metadata that links it to its parent.

<figure class="dg">
--8<-- "snippets/diagrams/persist-thread-history.svg"
<figcaption><strong>Figure 2.</strong> Every super-step appends a checkpoint: the newest one answers where the thread stopped, and the parent links answer how it arrived.</figcaption>
</figure>

Four checkpoints appear for a run of two nodes that pauses on an interrupt. The first records the
seeded input, the middle ones record the merged state after each step, and the dashed one is the
paused state whose `next` still lists the interrupted node. `get_state` returns the newest
checkpoint; `get_state_history` walks the `parent_id` chain and returns every row, newest first.

A checkpoint is written between super-steps, never inside one. That placement is why resume,
time travel and interrupts all work from the same object.

## How the layers fit together

One supervised run touches both layers, in this order:

1. The input seeds the channels; with a checkpointer, the seeded state is persisted as the first
   checkpoint of the thread.
2. Each super-step runs, its writes merge, and a checkpoint is written when durability asks for one.
3. A node that needs shared data calls the store: `put` writes a document, `get` and `search` read
   one back.
4. A pause — `interrupt()`, a static breakpoint, a crash — leaves the newest checkpoint as the place
   the next invocation starts from.
5. The next invocation on the same `thread_id` restores the checkpoint and continues; a fresh
   `thread_id` starts an empty chain over the same store.

| Layer | Unit | Written | Read by |
|---|---|---|---|
| Checkpointer | One thread, one row per checkpoint | Between super-steps | `get_state`, `get_state_history`, resume |
| Store | One namespace plus key | Whenever a node calls `put` | Any thread, any run, `search` |

The store can also be attached per run: `RunConfig::with_store` overrides the compiled store for a
single run, and `StateGraph::with_store` sets it while the graph is built. The checkpointer has no
per-run override — a compiled graph either has one or it does not, and the thread id decides which
chain a run appends to.

## Compiling with one or both

`compile()` takes both layers as keyword arguments. Either can be omitted.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(
    checkpointer=lg.InMemorySaver(),   # per-thread state
    store=lg.InMemoryStore(),          # cross-thread data
)
print(app.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))   # {'value': 1}
```

The `thread_id` is not optional once a checkpointer is attached. A run without one fails with
`ValueError: Checkpointer requires one or more of the following 'configurable' keys: thread_id,
checkpoint_ns, checkpoint_id`, rather than silently persisting nothing.

A graph without a checkpointer is stateless: `interrupt()` still returns its payload, but the pause
has no thread to live on, and `Command(resume=...)` refuses to start:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # no checkpointer
print(app.invoke({"answer": None}))                    # {'answer': None, '__interrupt__': [...]}

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

### Durability

`durability` decides how often a run writes checkpoints:

| Value | Writes | Choose when |
|---|---|---|
| `"sync"` | After every super-step | A crash must lose at most the step in progress |
| `"async"` | Queued to a background writer; the queue is flushed when the run finishes or pauses | Write latency matters and a crash may lose the newest steps |
| `"exit"` | The input, interrupt and final checkpoints only | The thread is a log of runs, not a resumable cursor |

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

print(app.invoke({"value": 0}, {"configurable": {"thread_id": "d"}}, durability="sync"))  # {'value': 1}
print(len(list(app.get_state_history({"configurable": {"thread_id": "d"}}))))            # 3
```

The three rows are the input checkpoint, the step checkpoint and the final one. The same run with
`durability="exit"` keeps one row.

## Choosing a layer

| Need | Layer | Choose when |
|---|---|---|
| Continue a run after a pause, an approval or a crash | Checkpointer | Work spans more than one invocation |
| Inspect what happened, step by step | Checkpointer | History is read for debugging, audit or replay |
| Fork a run to try another path | Checkpointer | An alternative branch must be compared with the original |
| Remember a user across conversations | Store | Data is keyed by an entity, not by a run |
| Recall by similarity rather than exact key | Store with an index | The backend has an embedder configured |
| No persistence at all | Neither | The graph is a pure function of its input |

A graph that needs both compiles with both. The checkpointer follows the conversation; the store
holds what should survive it.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `Checkpointer requires … 'configurable' keys` | A checkpointer is configured but the run has no thread | Pass `{"configurable": {"thread_id": …}}` |
| `get_state` returns `values={}` | The thread never ran | Check the id; a new id starts empty |
| Resume raises `RuntimeError` | The graph was compiled without a checkpointer | Compile with a saver and a thread |
| Store writes vanish between runs | `InMemoryStore` lives in the process | Use a shared backend for long-lived data |
| History is longer than expected | `durability` keeps every step | `prune_thread`, or `durability="exit"` |
| Two layers configured, one ignored | The store was passed to `RunConfig`, not to `compile` | Set it where the graph is compiled |

## LangGraph interop

| This library | LangGraph 1.2.25 |
|---|---|
| `compile(checkpointer=…, store=…)` | Identical |
| `InMemorySaver`, `SqliteSaver`, `RedisSaver`, `PostgresSaver` | Identical names |
| `get_state`, `get_state_history`, `update_state` | Identical |
| `durability="sync" \| "async" \| "exit"` | Identical values |
| `export_checkpoint` / `import_checkpoint` | `checkpoint_to_langgraph` on the Rust side |

`interop::checkpoint_to_langgraph` and `checkpoint_from_langgraph` convert a checkpoint at the JSON
level; the `msgpack` feature adds the LangGraph byte encoding. The module documentation states that
direct database interoperability with LangGraph's own msgpack serializer is not guaranteed, so move
threads through the exported document rather than by pointing both libraries at one table.

## Next steps

- [Checkpointers](checkpointers.md) — Save, inspect and resume a thread's state
- [Stores](stores.md) — Cross-thread key/value memory with namespaces and search
- [Memory](../memory.md) — Short-term thread memory versus long-term store memory
