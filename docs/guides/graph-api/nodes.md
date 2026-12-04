# Configure nodes

<p class="subtitle">Runtime context, retries, timeouts, error handlers and caching.</p>

A node is a function, but it can also carry runtime policy: retries, a timeout, an error handler and
a cache policy. All of them are declared where the node is registered.

## What a node call goes through

The options a node is registered with wrap the call: a cache hit short-circuits it, a retry policy
repeats it, a timeout bounds it, and an error handler replaces a final failure.

```mermaid
flowchart LR
    task["scheduled task"] --> cache{"cached?"}
    cache -- hit --> done["use the cached write"]
    cache -- miss --> attempt["run the node"]
    attempt --> timeout{"timed out?"}
    timeout -- yes --> retry{"retry policy<br/>allows another try?"}
    timeout -- no --> result{"raised?"}
    result -- no --> done
    result -- yes --> retry
    retry -- yes --> attempt
    retry -- no --> handler{"error handler?"}
    handler -- yes --> handled["handler writes"]
    handler -- no --> abort["run aborts"]
```

## Runtime context

A second parameter receives the run context, so a node does not need globals:

```python
import langgraph_rs as lg

def node(state, runtime):
    runtime.heartbeat()                       # refresh the node's timeout clock
    return {"value": state.get("value", 0) + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("node", node)
graph.add_edge(lg.START, "node")
graph.add_edge("node", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

The context exposes `context`, `store`, `control` (cooperative stop), `namespace`, `heartbeat()`
and `execution_info` (populated by the tracing/serving layers when present).

## Retries

`retry_policy=` takes a `RetryPolicy`: `max_attempts`, `initial_interval`, `backoff_factor`,
`max_interval`, `jitter` and `retry_on`.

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

Without `retry_on`, a failure is **not** retried (LangGraph behaves the same way): the policy is
opt-in per exception type.

## Timeouts

`timeout=` accepts seconds, a `timedelta` or a `TimeoutPolicy(run_timeout=..., idle_timeout=...)`.
!!! warning "Timeouts are async-only"

    A synchronous node runs on a worker thread that cannot be interrupted, so `compile()` rejects a
    timeout on a sync node instead of silently abandoning work.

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
except NodeTimeoutError as exc:          # the node's run timeout expired
    print(type(exc).__name__)
```

## Error handlers

`error_handler=` registers a fallback for that node. When the node fails permanently, the handler runs
with the state and its return value replaces the failed node's writes; the branch then continues from
the handler.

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

Inside the handler, `last_error()` returns the failure (node, message, attempts). Graph-wide routing
is also available with `add_error_edge(<node>, <handler>)`.

## Caching

`cache_policy=` + `compile(cache=...)` reuse a node's output for the same input:

```python
import langgraph_rs as lg

seen = {"n": 0}

def slow(state):
    seen["n"] += 1
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("slow", slow, cache_policy=lg.CachePolicy(ttl=60))
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

app = graph.compile(cache=lg.InMemoryCache())
print(app.invoke({"n": 0}), seen["n"])           # {'n': 1} 1
print(app.invoke({"n": 0}), seen["n"])           # {'n': 1} 1 — served from the cache
```

`CachePolicy(ttl=...)` sets the lifetime; a custom key function can be passed when the default
(node name + state) is not specific enough.

## Next steps

- [Visualize your graph](visualize.md) — Render the graph as Mermaid, PNG or DOT
- [Thinking in the Graph API](../thinking-in-graph-api.md) — Five decisions that determine how a graph reads
- [Functional API](../functional-api.md) — Wrap ordinary functions with persistence, interrupts and streaming
