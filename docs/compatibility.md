# Compatibility with LangGraph

`langgraph_rs` targets **LangGraph 1.2.22**. The goal is behavioural parity wherever a Rust +
CPython implementation allows it, with no reverse calls from Rust into the Python package.

## Migration is an import change

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.types import Command, interrupt, Send
- from langgraph.checkpoint.memory import InMemorySaver
- from langgraph.store.memory import InMemoryStore
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.types import Command, interrupt, Send
+ from langgraph_rs.checkpoint.memory import InMemorySaver
+ from langgraph_rs.store.memory import InMemoryStore
```

Graph definitions, node functions, `compile`, `invoke` / `stream` / `astream`, `get_state`,
`update_state`, `get_state_history` and the async API are unchanged. All 18 public `langgraph.*`
modules are importable as `langgraph_rs.*`, and every one of the 118 LangGraph-owned public names
in the 11 checked modules is present (verified in the test suite).

## How this is verified

| Layer | What it proves |
|---|---|
| Python test suite (~700 tests) | API surface, shapes, error messages |
| `benchmarks/parity.py` (101 scenarios) | element-by-element diff against **real** LangGraph 1.2.22 |
| `examples/*/compare.py` (10 features) | LangGraph / Python binding / native Rust produce the same result |
| Rust test suite | engine invariants, channels, checkpointing, async, persistence |

## Current known differences

These are the differences that still exist. Everything else — execution, checkpoints and history,
subgraph interrupt/resume, stream modes, retries/timeouts/caching, error routing, stores,
recursion limits, cancellation and resume — is aligned and covered by tests and parity scenarios.

### A. Language / thread-model limits

| Difference | Detail |
|---|---|
| Cancellation cannot interrupt a worker thread | After `ainvoke`/`astream` is cancelled the running node finishes, its result is discarded, and the node re-runs on resume; LangGraph stops immediately. Use the cooperative stop below when you need a graceful stop. |
| ~~Abandoning a stream does not stop the run~~ | Fixed (2026-11-30): `close()`/`aclose()` now stops the run at the next superstep boundary and keeps committed supersteps. |

### B. Extension-only API (no LangGraph counterpart)

| Difference | Detail |
|---|---|
| `AsyncStateGraph.astream` is collected | Two 0.2 s nodes still arrive together (`[0.42, 0.42]`); the LangGraph-compatible `StateGraph.astream` is incremental per superstep |
| `AsyncStateGraph` drives runs on Python threads | The native async executor does not interleave, so a worker thread drives it (reason recorded) |

### C. Data shapes

| Difference | Detail |
|---|---|
| Python objects with no JSON form are stored by reference | Usable in-process; restoring the checkpoint in another process yields a placeholder |
| `Interrupt` is not a dataclass | `dataclasses.is_dataclass()` is `False` (equality, hashing and repr match) |
| ~~`created_at` format~~ | Fixed: both use microseconds and `+00:00`; the clock is millisecond-precise, so the last three digits are always zero |
| Empty list-channel defaults | The final checkpoint may omit the `[]` default (LangGraph materialises it on some paths) |
| `runtime.store` is a bridge object | Implements `BaseStore` (`batch`, `abatch`, `isinstance`) but is not the instance passed to `compile()` |

### D. Deliberate trade-offs

| Difference | Detail |
|---|---|
| `runtime.heartbeat()` uses a process-wide counter | Sequential nodes time out exactly like LangGraph; **parallel** async nodes on one loop share the refresh |
| `Send` targets must be dicts | LangGraph accepts any JSON value as the node input; we raise instead of silently changing what a node sees |
| `debug` vs `tasks` chunk order | Same content; with `["debug","tasks"]` we emit debug first, LangGraph the reverse |
| Three-mode `values`/`tasks`/`debug` interleaving | `updates`+`tasks` is aligned; the relative position of `values` with three modes still differs |
| `get_delta_channel_history().writes` | Usually empty (the engine snapshots per step and does not keep per-step write detail) |

## Cooperative stop

The engine cannot interrupt a node mid-execution (nodes run on worker threads), so stopping is
cooperative: it stops at the next superstep boundary and keeps what was already committed.

```python
import threading
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()
graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "compat"}}
outcome = {}

def run():
    try:
        app.invoke({"value": 0}, config, control=control)
        outcome["result"] = "completed"
    except GraphDrained as exc:
        outcome["result"] = f"drained: {exc.reason}"

thread = threading.Thread(target=run)
thread.start()
control.request_drain("user pressed stop")   # raises GraphDrained at the next boundary
thread.join()
print(outcome["result"])
```

A node can do the same through `get_runtime().control.request_drain("reason")`. Abandoning a
stream (`close()` / `break`) triggers the same cooperative stop. Cancelling an await keeps
LangGraph's semantics: `CancelledError`, and the in-flight superstep is discarded.

## The long form

The per-round investigation log — every difference, how it was located, the measurement, and the
fix — is in the [compatibility audit](compatibility-audit.md). The Chinese detailed guide, which
includes the full verification notes for each feature, is
[available here](https://myhmars.github.io/langgraph-rs/zh/compatibility/).