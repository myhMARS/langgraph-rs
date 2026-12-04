# FAQ

<p class="subtitle">Short answers to the questions that keep coming up.</p>

## Which page answers the question

The questions below map onto one page each.

```mermaid
flowchart LR
    q["a question"] --> dropin{"swapping LangGraph?"}
    dropin -- yes --> compat["Compatibility"]
    dropin -- no --> stop{"stopping a long run?"}
    stop -- yes --> drain["Cooperative stop"]
    stop -- no --> state{"where does state live?"}
    state -- "in a thread" --> persistence["Checkpointers"]
    state -- "across threads" --> store["Stores"]
```

## Is this a drop-in replacement for `langgraph`?

For import paths, yes: `from langgraph_rs.graph import StateGraph`, `from langgraph_rs.types import
Command, interrupt, Send`, and the checkpointers under `langgraph_rs.checkpoint.*` mirror LangGraph's
layout. Behaviour matches except for the short list in [Compatibility](compatibility.md). The package
is deliberately named `langgraph_rs`, so both can be installed at once.

## Sync or async?

The default engine is synchronous: nodes run on scoped threads and a superstep's nodes run in
parallel. `async def` nodes are awaited on the caller's loop, so async graphs get the same
parallelism without a runtime in the default path.

## Why does `invoke` return a dict with keys I never set?

Aggregating channels start at their type's empty value, as in LangGraph: an unwritten
`Annotated[list, operator.add]` channel is `[]`, an `Annotated[int, operator.add]` is `0`. Use a
last-value channel (`{"key": "last_value"}`) when a key should stay absent until written.

## How do I stop a long run?

A node cannot be interrupted mid-execution, so stopping is cooperative: `control.request_drain(reason)`
stops at the next superstep boundary, keeps committed work, and raises `GraphDrained`. See
[Cooperative stop](guides/cooperative-stop.md). Cancelling an `await ainvoke(...)` instead discards
the in-flight superstep, matching LangGraph.

## Where is the state stored?

`InMemorySaver` for tests; `SqliteSaver`/`RedisSaver`/`PostgresSaver` for durability. Checkpoints are
JSON documents, so a thread can be inspected with any JSON tool; LangGraph's SQLite tables can be read
with `LangGraphSqliteReader`, and `msgpack` export produces LangGraph-compatible bytes.

## Can I use LangChain models and tools?

Yes — nodes are ordinary callables, and `langgraph_rs.prebuilt` mirrors LangGraph's `ToolNode` /
`create_react_agent` helpers for chat-model graphs.

## Does it call back into Python from Rust?

No. The engine never imports `langgraph_rs`; the Python package is a binding on top of the native
extension. `grep -rn "langgraph_rs" src/` stays clean apart from comments.

## How is parity with LangGraph verified?

Four layers: [the side-by-side page](comparison/index.md) (both halves executed in CI, output must be
identical), 102 parity scenarios in `benchmarks/parity.py`, the Python test suite (~710 tests), and the
three implementations per feature under `examples/`.

## Why is a stream's chunk order different with `["debug", "tasks"]`?

That is one of the recorded differences: both emit the same content, but LangGraph interleaves the two
modes per superstep while this engine emits a superstep's `debug` blocks before its `tasks` blocks.
Compare by content, not position — see [Compatibility](compatibility.md).

## How do I contribute a fix?

See [Contributing](contributing/index.md). Every change needs a failing-first test, a clean
`grep -rn "langgraph_rs" src/`, and a compatibility row if behaviour diverges.

## Which Python versions are supported?

3.12+ for the bindings, which is where `typing.TypedDict` works with pydantic out of the box: the
schemas are generated from the state definition, and a program written for 3.12 runs unchanged. There
is no compatibility layer for 3.10 and 3.11. The extension is built against the stable ABI (`abi3`),
so one wheel per platform covers every supported interpreter. Rust 1.85+ is required for edition 2024.

## Next steps

- [License](license.md) — MIT, plus the third-party dependency licences
