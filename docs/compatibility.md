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
| `Interrupt` objects | `dataclass` | Plain object; equality, hashing and `repr` match | `dataclasses.is_dataclass()` differs only |
| `runtime.store` identity | The instance passed to `compile()` | A thin bridge implementing `BaseStore` | Use the protocol (`get`/`put`/`search`/`batch`), not `is` |
| `stream_mode=["debug", "tasks"]` order | interleaves per superstep (`debug, debug, tasks, debug, tasks, …`) | emits `debug` blocks for a superstep before its `tasks` blocks | Compare by content, not by position |
| `Send(target, arg)` | Any JSON value | Must be a JSON object | Wrap scalars: `Send("w", {"i": i})` |
| `runtime.heartbeat()` counter | Per run | Process-wide | Only affects timeout accounting of parallel async nodes |
| `entrypoint.stream(stream_mode="values")` | Yields only the final value | Echoes the input first (`[3, 7]` vs `[7]`) | Compare the last chunk |
| `entrypoint.stream(stream_mode="updates")` | `{'task': …}` then `{'entrypoint': …}` | A single `None` chunk | Use `invoke` for the result; the functional stream is not per-task |
| ~~`stream_mode="tools"` payload~~ | Fixed: `tool-finished` carries the `ToolMessage` (with the same id as the state message) | same | — |
| `astream_events(..., version="v3", live=False)` | the same `values` as the live lane | the first `values` chunk is missing | keep `live=True` (the default) |
| `with SqliteSaver.from_conn_string(path)` | Closes on exit; reuse raises `sqlite3.ProgrammingError` | Closes on exit too (`close()`, WAL checkpointed, handle released); reuse raises `RuntimeError` naming the closed database | Catch `RuntimeError` instead of `sqlite3.ProgrammingError` when reusing a closed saver |
| `app.nodes` / `app.channels` | Maps of name to the node/channel object | Maps of name to `None`, keyed the same way | Use `in` / `list()` for introspection; the objects themselves are not exposed |
| `ToolNode(store=...)` | A node-level store for `InjectedStore` tools | Accepted only as `None`; an explicit store raises `NotImplementedError` | Pass `store=` to `compile()`: the run context injects it |
| `InMemorySaver(serde=...)` / `factory=...` | A custom serializer controls the checkpoint bytes | Accepted only as `None`; a custom one raises `NotImplementedError` | Checkpoints are written with the LangGraph-compatible msgpack encoding, so a different serializer would make them unreadable on the other side |
| `inspect.signature(app.invoke)` | names every keyword LangGraph accepts | `(input, config=None, *, durability=None, **kwargs)`: the same keywords are accepted at run time, but the signature does not list them | rely on the call succeeding rather than on the signature |
| `AsyncStateGraph.astream` | — (no such class) | Extension-only builder; its `astream` collects chunks instead of streaming per superstep | Use `StateGraph` + `async def` nodes for incremental delivery |

Aligned and therefore no longer listed: `created_at` formatting, `Interrupt` equality, pause payload
shape, `get_delta_channel_history` (neither side has it), static breakpoints, `Command`
routing, subgraph namespaces and resumption, `stream_mode="tools"` (both sides emit
`tool-started` / `tool-finished`), and the default value of an unwritten reducer channel
(`[]`, `0`, `""`, `{}` are materialised on both sides).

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
