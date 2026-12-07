# Compatibility

<p class="subtitle">The migration path, plus the differences split into missing behaviour and extensions.</p>

`langgraph_rs` targets **LangGraph 1.2.25**, and every 1.2.x release is covered by the same surface. A
program written for LangGraph generally runs unchanged apart from its import lines; what remains is a
short list of behaviour that is missing or delayed, and a shorter list of behaviour this package adds.

## How migration works

The migration is an import rewrite. Graph definitions, node functions, `compile`, `invoke`, `stream`,
`astream`, `get_state`, `update_state`, `get_state_history` and the async API keep their names and
their shapes.

<figure class="dg">
--8<-- "snippets/diagrams/compat-migration-path.svg"
<figcaption><strong>Figure 1.</strong> Only the import lines change: the graph API, compilation, invocation, streaming and state reads keep their names, and two behaviours need a look after the first run.</figcaption>
</figure>

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.types import Command, interrupt, Send
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.types import Command, interrupt, Send
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

The module layout mirrors LangGraph's on purpose: `graph`, `types`, `checkpoint.memory`, `prebuilt`,
`errors` and `config` all exist under the new package name. A program that imports from those modules
therefore needs no other edit, which is the property the two rows at the bottom of the figure qualify —
cancellation and tracing are the two places where a first run can behave differently.

## How parity is measured

The parity claim is measured rather than asserted, on four layers.

| Layer | What it covers |
|---|---|
| [Side-by-side page](comparison/index.md) | 10 programs written against both libraries; both halves run in CI and must print identical output |
| Python test suite (866 tests) | API surface, payload shapes, error messages |
| `benchmarks/parity.py` (102 scenarios) | Element-by-element diff against real LangGraph 1.2.25 |
| Documentation checks | Every Python snippet on this site runs against the assembled package |

## Missing LangGraph behaviour

These are places where a program written for LangGraph can observe that a behaviour is not fully
implemented. Most are graceful degradations rather than crashes.

<figure class="dg">
--8<-- "snippets/diagrams/compat-differences.svg"
<figcaption><strong>Figure 2.</strong> The differences have two directions: behaviour that is delayed or absent when porting from LangGraph, and behaviour that only exists here and has to be removed when porting back.</figcaption>
</figure>

| Situation | LangGraph 1.2.25 | langgraph_rs | Impact and workaround |
|---|---|---|---|
| Cancelling a run whose node is executing | Cancels at once; the in-flight node's result is dropped | The node finishes, its result is dropped, and it re-runs on resume | Use the cooperative stop below for a graceful stop |
| Abandoning a stream (`close()` or `break`) | Cancels at once | Stops at the next super-step boundary, keeping committed super-steps | The committed state is correct; cancellation is delayed by one boundary |
| An async-generator node (`async def node(state): … yield …`) | Driven as a coroutine; `ainvoke` collects the yielded writes | The call returns an async-generator object, which is not a node output: `InvalidUpdateError: Expected dict, got <async_generator object …>` | Return the dict from a coroutine; emit progress with `get_stream_writer()` |
| A sync-generator node (`def node(state): … yield …`) | Works under `invoke` and `ainvoke` | Rejected the same way: `Expected dict, got <generator object …>` | Return the dict directly instead of yielding it |
| Node-written chunks under `debug`, `tasks` or `checkpoints`, under a one-element stream-mode list, or under a `Command` input | Delivered as written | Collected when the node returns, so they arrive one node late | Use a single mode string and avoid those three modes, or read the run through `stream_live` / `stream_events` |
| Node-written chunks from `AsyncCompiledGraph.astream()` | Delivered as written | Buffered per node unless the call passes `live_sink=` | Pass `live_sink`, or use `stream_events` / `stream_live` |
| State values with no JSON form (an arbitrary Python object) | Serialised into the checkpoint with msgpack | Stored as `{"__langgraph_rs_object__": id}`, a reference into a process-local table (at most 4096 entries) | Keep state JSON-serialisable; keep live objects in `context` or a store and put a key in the state |
| `AsyncStateGraph(input_schema=…, output_schema=…, private_schema=…, managed_values=True)` | Applies the channel views | The keywords are accepted and ignored: the async builder takes the state schema only | Build with `StateGraph` and await the result — `ainvoke` and `astream` exist on its compiled graph |
| `langgraph.pregel.Pregel()` and `NodeBuilder` construction | Real classes that build the runtime | Names and the `isinstance` relationship exist; constructing either raises `NotImplementedError` | Build graphs with `StateGraph`; a compiled graph is a `Pregel` instance, so type checks pass |
| `langgraph._internal.*` imports | Part of the package | Absent | Private in both; no supported program imports it |
| `InMemoryCache` cached node values | `cache.get` returns the node's write sequence | `get` / `set` / `aget` / `aset` / `clear` are implemented and drive the engine, but engine entries are stored as `CachedOutput` dicts under a private namespace | Use the cache protocol for custom keys; treat engine entries as internal |
| `add_node(trace_policy=...)` | Transforms the node's own LangSmith trace payloads (`process_inputs` / `process_outputs`) | Accepted and ignored: this package has no LangSmith exporter | Only relevant when LangSmith tracing is configured |

## Extensions in langgraph_rs

These are additions that LangGraph 1.2.25 does not provide. A LangGraph program does not need them, so
they are removed when porting in the other direction.

| Situation | langgraph_rs | LangGraph 1.2.25 | Porting note |
|---|---|---|---|
| `StateGraph({...})` (a mapping literal) | Accepted as an untyped, permissive schema | `TypeError: unhashable type: 'dict'`; a `TypedDict` class or `dict` is required | Extension only; use the `TypedDict` form when the program must run on both |
| `InMemoryStore(ttl=...)` | A default TTL is accepted and applies to every item | `InMemoryStore()` takes no `ttl` (it is per-`put` and unsupported in memory) | Extension only |
| `AsyncStateGraph.astream` | Extension-only builder; `astream` collects chunks instead of streaming per super-step, and per-node `input_schema` / managed values are not wired into the async builder | No such class | Use `StateGraph` with `async def` nodes for incremental delivery |

## Cooperative stop

Because a node runs on a worker thread, stopping is cooperative: the engine stops at the next super-step
boundary and keeps what was already committed.

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

control = lg.RunControl()
control.request_drain("user pressed stop")     # raises GraphDrained at the next boundary

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "compat"}}
try:
    app.invoke({"value": 0}, config, control=control)
    print("completed")
except GraphDrained as error:
    print("drained:", error.reason)
print(app.get_state(config)["next"])
```

```text
drained: user pressed stop
('__start__',)
```

A node can request the same stop through `get_runtime().control.request_drain("reason")`, and the thread
resumes with `invoke(None, config)` from wherever it stopped. [Cooperative stop](guides/cooperative-stop.md)
covers the full picture, including the difference between a drain and a cancellation.

## Historical detail

The round-by-round investigation log — every difference found, how it was measured, what fixed it —
lives in the repository as `docs/compatibility-audit.md`. It is not part of the site because it
describes history rather than current behaviour.

## Next steps

- [Performance report](performance-report.md) — Measurement method, optimisations and current results
- [Performance audit](performance-audit.md) — The audit behind the numbers, including reverted experiments
- [Contributing](contributing/index.md) — Build, test, layout and what a change needs
