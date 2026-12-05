# Stop a run early

<p class="subtitle">Stop at a super-step boundary and keep the completed work.</p>

A run stops cooperatively: the engine checks a control object between super-steps, so a node that is
already executing finishes, its writes commit, and the thread stays resumable. Nothing is killed and no
committed write is lost, which is what separates a drain from an abort.

## The problem

A long run has to surrender when a quota is exhausted, and the work already done has to survive the
stop. The program drains the run from inside a node, inspects where it stopped, and then finishes the
remaining work on the same thread.

<figure class="dg">
--8<-- "snippets/diagrams/ex-drain-boundary.svg"
<figcaption><strong>Figure 1.</strong> The request is honoured at the boundary after the current super-step, the error carries the reason, and the snapshot keeps the committed values with <code>next</code> pointing at the work that did not run.</figcaption>
</figure>

The check sits between super-steps rather than inside them. A node cannot be interrupted while it runs,
so a long node delays the stop by its own duration; in exchange, the state of the run is always a
committed one.

## The program

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained
from langgraph_rs.runtime import get_runtime


def first(state):
    get_runtime().control.request_drain("quota exhausted")
    return {"value": state["value"] + 1, "steps": ["first"]}


def second(state):
    return {"value": state["value"] + 1, "steps": ["second"]}


graph = lg.StateGraph({"value": "last_value", "steps": "append"})
graph.add_node("first", first)
graph.add_node("second", second)
graph.add_edge(lg.START, "first")
graph.add_edge("first", "second")
graph.add_edge("second", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "drain-in-node"}}

try:
    app.invoke({"value": 0, "steps": []}, config)
except GraphDrained as error:
    print("drained:", error.reason)

snapshot = app.get_state(config)
print(snapshot["values"], snapshot["next"])
print(app.invoke(None, config))
```

```text
drained: quota exhausted
{'steps': ['first'], 'value': 1} ('second',)
{'steps': ['first', 'second'], 'value': 2}
```

`first` runs to completion and its writes commit before the engine notices the request, so the
checkpoint holds `value: 1` and `steps: ['first']`. `next` is `('second',)`, the node that never ran.
Resuming with `invoke(None, …)` picks the thread up where it stopped and finishes with `value: 2`,
without repeating `first`.

## Draining from the caller

A caller that already knows the run should stop can drain before it starts, which needs no thread and
no timing coordination.

```python
import langgraph_rs as lg

control = lg.RunControl()
control.request_drain("cancel before start")

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "pre"}}
try:
    app.invoke({"value": 0}, config, control=control)
    print("completed")
except Exception as error:
    print(type(error).__name__)

print(app.get_state(config)["next"])
```

```text
GraphDrained
('__start__',)
```

`next` names the entry point because nothing ran at all: the request was already visible at the first
check. The same `RunControl` object can be handed to several runs, and `drain_reason()` reports the
reason the caller supplied.

## The three ways to stop

| Action | Effect on the run | What the caller sees |
|---|---|---|
| `control.request_drain("reason")` | Stops at the next boundary, keeps committed super-steps, resumable | `GraphDrained` with `reason` |
| Abandoning a stream (`close()`, or `break` out of a stream) | The same boundary stop with the progress so far | The stream ends without the last chunks |
| Cancelling the task (`task.cancel()`) | The node finishes, its result is dropped, and it re-runs on resume | `CancelledError` |

The first two are the graceful forms: the thread is consistent and the next call continues it. The
third is cancellation, where the in-flight super-step is discarded.

## Why it works

1. `request_drain(reason)` sets a flag on the control object; it is not a signal into a thread.
2. The engine tests that flag between super-steps, so the step that is running completes and its writes
   merge normally.
3. The test fails the run with `GraphDrained { reason }`, after the checkpoint of the finished step has
   been written.
4. `invoke(None, config)` reads the latest checkpoint, sees `next = ('second',)`, and schedules exactly
   the work that did not run.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| Expecting a node to stop mid-execution | The node runs to its end; the stop happens afterwards | Check the control inside a long node if the duration matters |
| Draining without a checkpointer | There is no committed state to resume from | Compile with a saver when a stop must be recoverable |
| Treating `GraphDrained` as a failure | It is a cooperative stop, not an error in the graph | Catch it separately from other errors |
| Expecting an empty `next` after the stop | `next` names the work that did not run | Resume with `invoke(None, …)`, or inspect `next` |
| Resuming on a different thread id | The new thread starts from nothing | Resume with the same `thread_id` |

## Next steps

- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
