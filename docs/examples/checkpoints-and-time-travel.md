# Checkpoints and time travel

<p class="subtitle">Replay a thread and fork it from an earlier step.</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "h"}}
app.invoke({"value": 0}, config)

# History is newest-first; metadata["step"] is the step that produced the row.
print([(row.metadata["step"], row.values) for row in app.get_state_history(config)])
# [(1, {'value': 1}), (0, {'value': 0}), (-1, {})]

# Fork from a checkpoint: take its id and pass it back with a new input.
row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {"thread_id": "h", "checkpoint_id": row.config["configurable"]["checkpoint_id"]}}
print(app.invoke({"value": 10}, fork))            # {'value': 11}
```

## The graph, and the timeline it leaves

```mermaid
flowchart LR
    start(["START"]) --> a["step a"]
    a --> b["step b"]
    b --> c["step c"]
    c --> finish(["END"])
    a -.->|checkpoint| h1[("step 1")]
    b -.->|checkpoint| h2[("step 2")]
    c -.->|checkpoint| h3[("step 3<br/>latest")]
    h2 -.->|replay or fork| b
```

## What it demonstrates

- History is newest-first; `metadata["step"]` says which super-step produced the row.
- Replaying a checkpoint re-runs from that point with the stored state.
- A fork is a new run against an old `checkpoint_id`, so the original thread is untouched.

## Variations

Print `.next` on each history row to see what was scheduled next. `update_state(..., as_node=...)`
moves that pointer, which is how a thread is re-routed after a code change.

## Next steps

- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
- [Memory and stores](memory-store.md) — Facts that outlive the thread
- [Async nodes](async-nodes.md) — Awaiting nodes and concurrent super-steps
