# Time travel

<p class="subtitle">Inspect a thread's history, replay from a checkpoint, or fork it.</p>

Every super-step that produced a checkpoint can be inspected, replayed, or branched from. That is
time travel: the thread's history is an addressable chain rather than "the latest state".

## The thread is a timeline

Every super-step writes a checkpoint. Replaying re-runs from one of them; a fork starts a new branch
from a modified state and leaves the original alone.

```mermaid
flowchart LR
    s0["step 0<br/>input"] --> s1["step 1"]
    s1 --> s2["step 2"]
    s2 --> s3["step 3<br/>latest"]
    s1 --> f1["fork: step 2'<br/>modified state"]
    f1 --> f2["fork: step 3'"]
    replay["replay from step 1"] -.-> s1
```

`get_state_history` returns the checkpoints newest first, and each row carries its `step` in
`metadata`.

## Inspect the history

`get_state_history` returns the thread newest-first. Each row is a `StateSnapshot` carrying the
values, the `next` nodes, the step number and the checkpoint id.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "history"}}
app.invoke({"value": 0}, config)

for row in app.get_state_history(config):
    print(row.metadata["step"], row.values, row.next)
# 1 {'value': 1} ()
# 0 {'value': 0} ('inc',)
# -1 {}          ('__start__',)
```

`limit=` and `before=` (a checkpoint id) page through long threads without materialising everything.

## Replay from a checkpoint

Passing a checkpoint id with **no** input re-runs from that point: the nodes after it execute again
(including model calls and API requests) and the result becomes a new branch on the thread.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "replay"}}
app.invoke({"value": 0}, config)

row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
replay = {"configurable": {
    "thread_id": "replay",
    "checkpoint_id": row.config["configurable"]["checkpoint_id"],
}}
print(app.invoke(None, replay))                 # replays "inc" from step 0
```

## Fork with modified state

The same call **with** input patches the state first, which explores an alternative path:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "fork"}}
app.invoke({"value": 0}, config)

row = next(r for r in app.get_state_history(config) if r.metadata["step"] == 0)
fork = {"configurable": {
    "thread_id": "fork",
    "checkpoint_id": row.config["configurable"]["checkpoint_id"],
}}
print(app.invoke({"value": 10}, fork))          # {'value': 11}
print(len(list(app.get_state_history(config)))) # both branches are kept
```

## Interrupts are re-triggered

Replaying across a pause re-runs the interrupting node, so `interrupt()` raises again and the run
pauses for a fresh answer. That is deliberate: the pause exists *inside* the node, and the node
re-runs from the top.

## Subgraphs

A subgraph gets its own namespace, so its checkpoints can be inspected and forked per namespace.
`get_state(..., subgraphs=True)` exposes them; see [Subgraphs](subgraphs.md).

## Editing state without replaying

To change the state and continue forward, `update_state(config, values, as_node=...)` writes a new
checkpoint instead of branching from an old one. The full thread
mechanics are in [Persistence](persistence/index.md).

## Next steps

- [Fault tolerance](fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Streaming](streaming.md) — Stream state updates, custom events, model tokens and tool calls
