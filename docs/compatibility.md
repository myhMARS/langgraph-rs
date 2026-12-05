# Compatibility

<p class="subtitle">The migration path and the behavioural differences that remain.</p>

`langgraph_rs` targets **LangGraph 1.2.25** (the current release); earlier 1.2.x releases are covered by the same surface. Everything that is not listed on this page behaves the
same on both sides — same results, same shapes, same call sequence.

The parity claim is measured, not asserted:
| Layer | What it covers |
|---|---|
| [Side-by-side page](comparison/index.md) | 10 programs written against both libraries; both halves are executed in CI and must print identical output |
| Python test suite (~700 tests) | API surface, payload shapes, error messages |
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

## How to read the differences table

Every row falls into one of three states, and only the third needs a change on the caller's side.

```mermaid
flowchart LR
    row["a row in the table"] --> same{"same on both sides?"}
    same -- yes --> aligned["aligned<br/>nothing to do"]
    same -- no --> differs{"needs a workaround?"}
    differs -- no --> note["documented difference<br/>read the note"]
    differs -- yes --> action["a one-line change<br/>listed in the row"]
```

## Behavioural differences
| Situation | LangGraph 1.2.25 | langgraph_rs | What to do |
|---|---|---|---|
| Cancelling a run whose node is executing | Cancels at once; the in-flight node's result is dropped | The node finishes, its result is dropped, and it re-runs on resume | Use the cooperative stop below for a graceful stop |
| Abandoning a stream (`close()` / `break`) | Cancels at once | Stops at the next superstep boundary, keeping committed supersteps | — |
| ~~`StateGraph(dict)` (untyped state)~~ | Fixed: one `__root__` channel — a node's return value replaces the state and two writers in one superstep raise `InvalidUpdateError` on both sides | same | — |
| `stream_mode=["debug", "tasks"]` order | interleaves per superstep (`debug, debug, tasks, debug, tasks, …`) | emits `debug` blocks for a superstep before its `tasks` blocks | Compare by content, not by position |
| `Send(target, arg)` | Any JSON value | Must be a JSON object | Wrap scalars: `Send("w", {"i": i})` |
| `entrypoint.stream(stream_mode="values")` | Yields only the final value | Echoes the input first (`[3, 7]` vs `[7]`) | Compare the last chunk |
| `entrypoint.stream(stream_mode="updates")` | `{'task': …}` then `{'entrypoint': …}` | A single `None` chunk | Use `invoke` for the result; the functional stream is not per-task |
| Functional-API snapshots | `get_state` / `get_state_history` expose the entrypoint's own values and advance one superstep per call | values are unwrapped to the entrypoint's value, but the shim's internal input/save channels make the step counter advance twice per call | read functional results with `invoke`; do not depend on functional step numbers |
| `StateGraph({...})` (a mapping literal) | `TypeError: unhashable type: 'dict'`; pass a TypedDict class or `dict` | accepted as an untyped, permissive schema | extension-only; remove when porting LangGraph code |
| `InMemoryStore(ttl=...)` | `InMemoryStore()` takes no `ttl` (it is per-`put` and unsupported in memory) | a default TTL is accepted and applies to every item | extension-only |
| `InMemoryCache.get` / `set` | the full `BaseCache` protocol (`get` / `set` / `aget` / `aset` / `clear`) | only `len` / `clear` are exposed; the native engine drives the cache internally | do not use the cache object as a mapping |
| `add_node(trace_policy=...)` | transforms the node's own LangSmith trace payloads (`process_inputs` / `process_outputs`) | accepted but ignored: the extension has no LangSmith exporter | only relevant when LangSmith tracing is configured |
| ~~`stream_mode="tools"` payload~~ | Fixed: `tool-finished` carries the `ToolMessage` (with the same id as the state message) | same | — |
| `CompiledStateGraph.attach_node` / `attach_edge` / `attach_branch` | Mutate a compiled graph in place (used by LangGraph's own builder internals) | Not exposed; the Rust graph is immutable after `compile()` | Build the graph through `StateGraph` before compiling |
| `InMemorySaver(serde=...)` / `factory=...` | A custom serializer controls the checkpoint bytes | Accepted only as `None`; a custom one raises `NotImplementedError` | Checkpoints are written with the LangGraph-compatible msgpack encoding, so a different serializer would make them unreadable on the other side |
| `AsyncStateGraph.astream` | — (no such class) | Extension-only builder; its `astream` collects chunks instead of streaming per superstep, and per-node `input_schema` / managed values are not wired into the async builder | Use `StateGraph` + `async def` nodes for incremental delivery |
| `DeltaChannel` snapshot bookkeeping | stores delta blobs plus `counters_since_delta_snapshot` metadata, snapshotting every `snapshot_frequency` updates | the reduced values and the `counters_since_delta_snapshot` metadata (including snapshot cadence) match; each checkpoint still stores the full value instead of a sentinel blob and history is not replayed from ancestor writes | compare state values and counters; internal blob storage differs |
| `NamedBarrierValue` | waits for every named writer, then exposes `None` for one superstep | Supported: the engine barrier is mapped, incomplete barriers are absent from node state, and a completed barrier reads as `None` (including snapshots) | — |
| `NamedBarrierValueAfterFinish` | waits for every named writer and only opens when the graph finishes | Rejected by the Python builder (`NotImplementedError`) | Use `NamedBarrierValue` if the finish-time semantics are not required |
| `checkpoint.serde.event_hooks` | `register_serde_event_listener` reports serializer allow-list events | the module imports, but no events are emitted | use it only for LangGraph's own serializer diagnostics |

Aligned and therefore no longer listed (including `astream_events(version="v3", live=False)` and
reusing a closed `SqliteSaver`, which now raises `sqlite3.ProgrammingError`):
`created_at` formatting, `Interrupt` (dataclass shape, equality, pause payload)
shape, `get_delta_channel_history` (both sides implement it and reconstruct the same values),
static breakpoints, `Command`
routing, subgraph namespaces and resumption, `stream_mode="tools"` (both sides emit
`tool-started` / `tool-finished`), and the default value of an unwritten reducer channel
(`[]`, `0`, `""`, `{}` are materialised on both sides). Also aligned: `update_state` on an empty
thread (creates the `source="update"` opening checkpoint), `update_state` addressed at a
`checkpoint_id` (forks from that checkpoint), and finding a history page with `before` (the first
row keeps its `PregelTask.result`) plus `get_state_history(config)` addressed at one checkpoint
(returns that row only). `get_state_history` / `aget_state_history` are lazy iterators, matching
LangGraph's generator / async-generator shape. `runtime.heartbeat()` refreshes the node's
idle-timeout budget exactly like LangGraph, so a long async node can stay alive while a silent one
times out. Functional-API task and entrypoint cache policies now memoize results per
the supplied `cache` object (including `key_func` and `ttl`). Builder introspection (`nodes`,
`edges`, `branches`, `channels`, `schemas`, `waiting_edges`, `compiled`) exposes the same
structures as LangGraph's builder. Compiled graphs expose `nodes` as `PregelNode` objects and
`channels` as channel instances (including `__start__`, `__pregel_tasks` and `branch:to:<node>`).
Node-level `ToolNode(store=...)` overrides the run store for `InjectedStore` tools.
The store passed to `compile(store=...)` is returned unchanged by `app.store`, `runtime.store`,
`get_store()` and injected `store` parameters (for `BaseStore` implementations; duck-typed stores
keep the native protocol bridge).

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
