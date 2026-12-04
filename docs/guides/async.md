# Async

<p class="subtitle">Await async nodes, run supersteps concurrently, and cancel safely.</p>

Async is opt-in. The same `StateGraph` accepts `async def` nodes; the engine awaits them on the
calling event loop, so a superstep's nodes run concurrently.

## Two lanes, one engine

The synchronous builder runs nodes on the caller's thread; the async builder hands each super-step to
the runtime, so parallel nodes overlap.

```mermaid
flowchart TB
    subgraph sync["StateGraph (sync)"]
        s1["super-step"] --> s2["node a"] --> s3["node b"]
    end
    subgraph asyn["AsyncStateGraph"]
        a1["super-step"] --> a2["node a"] --> a3["join"]
        a1 --> b2["node b"] --> a3
    end
    sync --> same["same merge,<br/>same checkpoints"]
    asyn --> same
```

The merge, the checkpoints and the streamed chunks are identical; only how the nodes are awaited
differs.

## Async nodes

```python
import asyncio
import langgraph_rs as lg

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))     # {'value': 1}
```

Sync and async nodes can be mixed in one graph; a sync node runs on a worker thread.

## Parallel supersteps

Nodes that start from the same superstep are awaited together — two 0.2 s nodes finish in ~0.21 s,
not 0.4 s. They must write through reducers (writing the same `last_value` channel twice in one
step raises `InvalidUpdateError`, exactly like LangGraph).

```python
import asyncio, time
import langgraph_rs as lg

async def make(value):
    async def node(state):
        await asyncio.sleep(0.2)
        return {"items": [value]}
    return node

async def main():
    graph = lg.StateGraph({"items": "append"})
    graph.add_node("a", await make(1))
    graph.add_node("b", await make(2))
    graph.add_edge(lg.START, "a")
    graph.add_edge(lg.START, "b")
    graph.add_edge("a", lg.END)
    graph.add_edge("b", lg.END)

    app = graph.compile()
    started = time.perf_counter()
    out = await app.ainvoke({"items": []})
    print(round(time.perf_counter() - started, 2), out)   # ~0.21 {'items': [1, 2]}

asyncio.run(main())
```

## The async API

| Call | Notes |
|---|---|
| `ainvoke` / `abatch` | coroutines; `abatch` respects `max_concurrency` |
| `astream` | async iterator over chunks |
| `astream_events` | LangChain-style events (v2) |
| `aget_state` / `aget_state_history` | async snapshot and history |
| `aupdate_state` / `abulk_update_state` | async state edits |
| `abatch_as_completed` | yields results as they finish |

For async graphs use `AsyncRedisSaver` / `AsyncPostgresSaver`. A synchronous saver (including SQLite)
still works: it is wrapped with `BlockingSaver` and its calls run on a blocking thread.

## Cancellation

Cancelling a task that awaits `ainvoke` raises `CancelledError` in the caller. The in-flight superstep
is discarded and the node re-runs on resume — LangGraph's behaviour. For a graceful stop use the
[cooperative stop](cooperative-stop.md) instead.

## `AsyncStateGraph` (extension-only)

`langgraph_rs.AsyncStateGraph` is an extra builder this project provides; it is not part of
LangGraph's API. Its `astream` is **collected** (it drives runs on a worker thread and buffers
chunks), so `StateGraph` with `async def` nodes is the form for per-superstep delivery.

## Rust side

Enable the `async` feature and use `AsyncStateGraph` from `langgraph_rs::tokio_runtime`; nodes are
async closures receiving the state by value. `AsyncRedisSaver` / `AsyncPostgresSaver` implement the
`AsyncCheckpointer` port.

## Next steps

- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
