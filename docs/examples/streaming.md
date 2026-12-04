# Stream a run

<p class="subtitle">The same run seen as values, updates and custom chunks.</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

Inside a node, `lg.custom(...)` emits custom events (consumed with `stream_mode="custom"`);
`stream_mode="messages"` emits model tokens.

## The graph and its streams

```mermaid
flowchart LR
    start(["START"]) --> step["step<br/>writes state"]
    step --> custom["custom<br/>progress event"]
    custom --> finish(["END"])
    step -.->|values, updates| consumer["the consumer"]
    custom -.->|custom| consumer
```

## What it demonstrates

- `updates` is one chunk per node: only the writes it returned.
- `values` is the whole state after each super-step, starting from the input.
- `custom` and `messages` cover what the state cannot express: ad-hoc events and model tokens.

## Variations

Pass a list of modes (`stream_mode=["updates", "values"]`) to get both lanes as
`(mode, payload)` pairs. `stream_mode="tasks"` adds the scheduling details of each node.

## Next steps

- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
- [Memory and stores](memory-store.md) — Facts that outlive the thread
