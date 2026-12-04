# Memory and stores

<p class="subtitle">Facts that outlive the thread.</p>

```python
import langgraph_rs as lg

def use_store(state, runtime):
    runtime.store.put(("cache",), "k", {"v": 1})
    return {"hit": runtime.store.get(("cache",), "k").value["v"]}

graph = lg.StateGraph({"hit": "last_value"})
graph.add_node("n", use_store)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"hit": 0}))                     # {'hit': 1}
```

Inside a node, `from langgraph_rs.config import get_store` returns the same object (or `None` when
no store is configured). `runtime.store` implements the `BaseStore` protocol (`batch`, `abatch`,
`isinstance`).

## The graph

```mermaid
flowchart LR
    start(["START"]) --> remember["remember<br/>writes a fact"]
    remember --> recall["recall<br/>reads the store"]
    recall --> finish(["END"])
    remember -.-> store[("store<br/>cross-thread")]
    recall -.-> store
```

## What it demonstrates

- `runtime.store` is available inside a node when the graph is compiled with `store=`.
- The store is keyed by namespace + key, and it outlives the thread.
- `runtime.store.get(...)` returns a document whose `.value` is the stored payload.

## Variations

Run the same graph from a second thread: the store is attached to the compiled graph, not to the
thread, so the key written by the first run is still there. `from langgraph_rs.config import
get_store` returns the same object, or `None` when no store is configured.

## Next steps

- [Async nodes](async-nodes.md) — Awaiting nodes and concurrent super-steps
- [Stop a run early](cooperative-stop.md) — Stop at a super-step boundary and keep the completed work
- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
