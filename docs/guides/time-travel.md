# Time travel

<p class="subtitle">Inspect a thread's history, replay from a checkpoint, or fork it.</p>

Every super-step that produced a checkpoint can be inspected, replayed, or branched from. That is time
travel: the thread's history is an addressable chain rather than "the latest state". The same
mechanism powers debugging, "try that again with a different input" and audit trails.

A thread is not a single state that gets overwritten. It is a sequence of checkpoints, each with an
id, a parent and the values after one step — and every id can be the starting point of a new run.

## A thread is a timeline

Each super-step appends a checkpoint, so the thread is a timeline with a newest entry and a chain of
parents behind it. Replay re-runs from one of them; a fork writes a modified state first and leaves
the original branch intact.

<figure class="dg">
--8<-- "snippets/diagrams/travel-branch.svg"
<figcaption><strong>Figure 1.</strong> A checkpoint of an earlier step can be the root of a second branch: the original path stays, the new one grows beside it.</figcaption>
</figure>

The upper row is the original run. The lower row starts at step 0 with a patched state, and the
resulting steps carry their own ids and their own `parent_id`. Nothing is rewritten: both paths remain
readable, and the newest checkpoint is the head of whichever branch ran last.

`get_state_history` returns the rows newest first, and each row carries its step in `metadata`.

## Inspecting the history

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
# -1 {} ('__start__',)
```

Step `-1` is the seeded input, step `0` is the state before the node ran, and step `1` is the finished
run. `limit=` and `before=` page through a long thread without materialising all of it; `before` is
exclusive.

## Replay from a checkpoint

Passing a checkpoint id with **no** input re-runs the graph from that point. The nodes after it
execute again — model calls, API requests and side effects included — and the result becomes a new
branch on the thread.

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
print(app.invoke(None, replay))                 # {'value': 1}
```

The state comes from the checkpoint, not from the caller. That is why the input is `None`: replay is
"run this again", not "run this with new data". The earlier rows are kept, and the replayed run appends
its own steps after them.

## Fork with a patched state

The same call **with** input patches the state before running, which explores an alternative path.

<figure class="dg">
--8<-- "snippets/diagrams/travel-replay-fork.svg"
<figcaption><strong>Figure 2.</strong> Replay runs from the stored state, a fork merges the invoke input into it first; both append to the same thread.</figcaption>
</figure>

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
print(app.invoke({"value": 10}, fork))           # {'value': 11}
print(len(list(app.get_state_history(config))))  # 6 — the original branch and the fork
```

The patched run starts at `{'value': 10}`, increments once, and appends three rows. The history now
holds six rows and two rows at step 1, one per branch: the original finished state and the fork's
input. `get_state` returns the newest head, which is the fork.

## Replay versus fork

| Goal | Call | Choose when |
|---|---|---|
| Re-run the same steps, same state | `invoke(None, config_with_checkpoint_id)` | A failure, a bad model answer or a changed node implementation must be retried |
| Try a different input from an earlier point | `invoke(input, config_with_checkpoint_id)` | An alternative must be compared with the original |
| Change state and continue at the head | `update_state(config, values, as_node=…)` | The thread should keep one path |
| Answer a pending interrupt | `Command(resume=…)` | The thread is paused, not finished |

Replay and fork both leave the earlier checkpoints untouched, which is why a fork never destroys the
evidence of the original attempt. Neither rewrites history: the thread only ever grows.

## Replay across an interrupt

Replaying across a pause re-runs the interrupting node, so `interrupt()` raises again and the run
pauses for a fresh answer. That is deliberate: the pause lives inside the node, and the node re-runs
from the top. The previous answer is not reused.

To answer a paused thread instead of re-running it, resume it — the checkpointer already holds the
pending task. The mechanics are on [Interrupts](interrupts.md).

## Editing state without replaying

`update_state` appends a checkpoint at the head of the thread instead of branching from an older one.
Nothing re-runs: the write is merged, a `source="update"` checkpoint is stored, and the next
invocation starts from there. The full mechanics are in
[Checkpointers](persistence/checkpointers.md).

## In the Rust API

The Rust crate exposes the same operations, with the thread and the checkpoint id as separate string
arguments:

| Call | Effect |
|---|---|
| `get_state_at(thread, checkpoint_id)` | The snapshot of one checkpoint |
| `get_state_history(thread)` | Every row, newest first |
| `get_state_history_filtered(thread, before, limit)` | One page of the chain |
| `replay_from(thread, checkpoint_id)` | Re-run from a checkpoint, no resume value |
| `resume_from(thread, checkpoint_id, value)` | Re-run from a checkpoint and feed a pending interrupt |
| `resume_with_updates(thread, value, updates)` | Answer and patch before continuing |
| `update_state_at(thread, checkpoint_id, updates, as_node)` | Edit at a checkpoint |

`resume_from` starts at a specific checkpoint and hands the pending node a resume value, which is the
Rust form of answering an old pause; `replay_from` is the same call without a value.
`update_state_at` edits at a checkpoint instead of appending at the head, and `resume_with_updates`
patches the state before it continues.

## Subgraphs

A child graph has its own checkpoint namespace, so its history can be read and branched per
namespace. The parent's `checkpoint_ns` selects it, and `get_subgraphs()` lists the children of a
compiled graph. See [Subgraphs](subgraphs.md) for the boundary rules.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `invoke(None, …)` replays nothing | The config has no `checkpoint_id` | Address the checkpoint explicitly |
| A replay changed the newest state unexpectedly | The replayed run became the new head | Read the branch by id, or fork deliberately |
| A fork lost the original result | The thread was rolled back instead of branched | Fork from a checkpoint, never edit the past |
| Replay re-sent a payment or an email | The node repeats its side effects | Guard side effects with state written in an earlier step |
| The history is shorter than expected | `prune_thread` removed old rows | Prune only the part time travel no longer needs |
| An old checkpoint id is rejected | The row was pruned or the thread was deleted | Keep the ids that must stay replayable |
| Replay paused again at the same node | The interrupt lives inside the node | Resume the paused thread instead of replaying |

## Next steps

- [Streaming](streaming.md) — Stream state updates, custom events, model tokens and tool calls
- [Event streaming](event-streaming.md) — A run object with typed projections instead of raw chunks
- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
