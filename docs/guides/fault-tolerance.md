# Fault tolerance

<p class="subtitle">Retries, timeouts and error handlers for nodes that fail.</p>

A node can fail, hang, or crash the process. Three mechanisms cover that: **retries** for transient
errors, **timeouts** for hangs, and **error handlers** for failures that need a fallback.

## What happens when a node fails

A failure walks one path: retry while the policy allows it, then the node's handler, then the run
aborts. An interrupt is never a failure.

```mermaid
flowchart TB
    invoke["node call"] --> ok{"raised?"}
    ok -- no --> done["write the result"]
    ok -- yes --> policy{"retry policy<br/>matches?"}
    policy -- yes attempts left --> invoke
    policy -- no --> handler{"error handler?"}
    handler -- yes --> handled["handler writes<br/>instead of the node"]
    handler -- no --> abort["run aborts<br/>Error::Node"]
    ok -.->|interrupt| pause["run pauses,<br/>never retried"]
```

A retried node must be idempotent: the side effects of the failed attempt are not rolled back.

## Retries

A retry policy is opt-in per exception type:

```python
import langgraph_rs as lg

calls = {"n": 0}

def flaky(state):
    calls["n"] += 1
    if calls["n"] < 3:
        raise RuntimeError("boom")
    return {"n": calls["n"]}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("flaky", flaky, retry_policy=lg.RetryPolicy(
    max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)
))
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 3}
```

`RetryPolicy` fields: `max_attempts`, `initial_interval`, `backoff_factor`, `max_interval`, `jitter`
and `retry_on`. Without `retry_on` nothing is retried — the same as LangGraph — so list the exception
types to absorb. Interrupts are never retried.

## Timeouts

Timeouts apply to **async** nodes, where the run can be cancelled at an await point:

```python
import asyncio
import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError

async def slow(state):
    await asyncio.sleep(0.2)
    return {"value": 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as exc:
    print(type(exc).__name__)
```

A synchronous node runs on a worker thread that cannot be interrupted, so `compile()` rejects a
timeout on a sync node instead of abandoning work silently. `TimeoutPolicy(run_timeout=...,
idle_timeout=...)` covers the two cases (whole node, or time since the last `heartbeat()`).

## Error handlers

`error_handler=` turns a permanent failure into a normal step: the handler runs with the state and its
return value replaces the failed node's writes.

```python
import langgraph_rs as lg

def boom(state):
    raise RuntimeError("nope")

def handle(state):
    return {"status": "handled"}

graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=handle)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))  # {'status': 'handled'}
```

Inside the handler, `last_error()` returns `{node, message, attempts}`. Graph-wide routing uses
`add_error_edge(node, handler)` when one handler serves several nodes.

## What a failure does to a run

| Where the failure happens | Result |
|---|---|
| Retried and then succeeds | The run continues; `NodeExecution` records the attempt count |
| Retried and gives up | The node fails; its handler runs, or the run aborts with `Error::Node` |
| Timeout (async) | `NodeTimeoutError` from the same path |
| Interrupt | Never a failure: the run pauses and can be resumed |

With a checkpointer, everything committed before the failure stays on the thread, so a later run
resumes from the last completed super-step instead of the beginning. That is also why side effects in a
node that may be retried must be idempotent.

## Durability and crashes

`durability` decides how much survives a process crash: `"sync"` writes every super-step (the default),
`"async"` writes in the background and can lose the newest step, `"exit"` writes only at the end. See
[Checkpointers](persistence/checkpointers.md).

## Next steps

- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Streaming](streaming.md) — Stream state updates, custom events, model tokens and tool calls
- [Event streaming](event-streaming.md) — A run object with typed projections instead of raw chunks
