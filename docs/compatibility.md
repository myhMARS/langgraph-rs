# Compatibility

<p class="subtitle">The migration path, plus the differences split into missing behaviour and extensions.</p>

`langgraph_rs` targets **LangGraph 1.2.25** (the current release); earlier 1.2.x releases are covered by the same surface. Everything that is not listed on this page behaves the
same on both sides — same results, same shapes, same call sequence.

The parity claim is measured, not asserted:
| Layer | What it covers |
|---|---|
| [Side-by-side page](comparison/index.md) | 10 programs written against both libraries; both halves are executed in CI and must print identical output |
| Python test suite (857 tests) | API surface, payload shapes, error messages |
| `benchmarks/parity.py` (102 scenarios) | element-by-element diff against real LangGraph 1.2.25 |

## Migration is an import change

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.types import Command, interrupt, Send
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.types import Command, interrupt, Send
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

Graph definitions, node functions, `compile`, `invoke` / `stream` / `astream`, `get_state`,
`update_state`, `get_state_history` and the async API are unchanged.

## Missing LangGraph behaviour

These are places where code written for LangGraph can observe that a behaviour is not fully
implemented. Most are graceful degradations, not crashes.

| Situation | LangGraph 1.2.25 | langgraph_rs | Impact / workaround |
|---|---|---|---|
| Cancelling a run whose node is executing | Cancels at once; the in-flight node's result is dropped | The node finishes, its result is dropped, and it re-runs on resume | Use the cooperative stop below for a graceful stop |
| Abandoning a stream (`close()` / `break`) | Cancels at once | Stops at the next superstep boundary, keeping committed supersteps | The committed state is correct; cancellation is delayed by one boundary |
| `InMemoryCache` cached node values | `cache.get` returns the node's write sequence | `get` / `set` / `aget` / `aset` / `clear` are implemented and drive the engine, but engine entries are stored as `CachedOutput` dicts under a private namespace | Use the cache protocol for your own keys; treat engine entries as internal |
| `add_node(trace_policy=...)` | transforms the node's own LangSmith trace payloads (`process_inputs` / `process_outputs`) | accepted but ignored: the extension has no LangSmith exporter | Only relevant when LangSmith tracing is configured |
| `InMemorySaver(factory=...)` and the bundled savers' `factory=` | a `defaultdict` factory controls the in-memory storage maps and their cleanup | `factory=` raises `NotImplementedError`; the native savers use Rust-owned storage | Use a custom Python checkpointer when a custom storage factory is required |
| `NamedBarrierValueAfterFinish` | waits for every named writer and only opens when the graph finishes | accepted; deferred joins via `add_edge([...], target)` run once, but the channel opens as soon as every writer wrote and `stream_mode="tasks"` omits the `join:<sources>:<target>` trigger | Use a deferred target for join behaviour; exact finish-time opening is not modelled |
| `checkpoint.serde.event_hooks` | `register_serde_event_listener` reports serializer allow-list events | the module imports, but no events are emitted | Use it only for LangGraph's own serializer diagnostics |

## Extensions in langgraph_rs

These are additions that LangGraph 1.2.25 does not provide. A LangGraph program does not need
them, so remove them when porting in the other direction.

| Situation | langgraph_rs | LangGraph 1.2.25 | Porting note |
|---|---|---|---|
| `StateGraph({...})` (a mapping literal) | accepted as an untyped, permissive schema | `TypeError: unhashable type: 'dict'`; pass a TypedDict class or `dict` | Extension-only; remove when porting LangGraph code |
| `InMemoryStore(ttl=...)` | a default TTL is accepted and applies to every item | `InMemoryStore()` takes no `ttl` (it is per-`put` and unsupported in memory) | Extension-only |
| `AsyncStateGraph.astream` | extension-only builder; `astream` collects chunks instead of streaming per superstep, and per-node `input_schema` / managed values are not wired into the async builder | — (no such class) | Use `StateGraph` + `async def` nodes for incremental delivery |

## Cooperative stop

Because a node runs on a worker thread, stopping is cooperative: it stops at the next superstep
boundary and keeps what was already committed.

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

A node can do the same through `get_runtime().control.request_drain("reason")`. See
[Cooperative stop](guides/cooperative-stop.md) for the full picture.

## Historical detail

The round-by-round investigation log (every difference found, how it was measured, what fixed it)
lives in the repository as `docs/compatibility-audit.md`; it is not part of the site because it
describes history rather than current behaviour.

## Next steps

- [Performance report](performance-report.md) — Measurement method, optimisations and current results
- [Performance audit](performance-audit.md) — The audit behind the numbers, including reverted experiments
- [Contributing](contributing/index.md) — Build, test, layout and what a change needs
