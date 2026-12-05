# Event streaming

<p class="subtitle">A run object with typed projections instead of raw chunks.</p>

`stream` delivers raw chunks: one value per stream mode. **Event streaming** delivers a run object
whose attributes are typed projections over the same run — `run.values`, `run.messages`,
`run.subgraphs`, `run.interrupts`, `run.output` — so a consumer reads a shape instead of dispatching
on a mode string.

The two APIs exist on different sides of this repository, and the difference matters. The Python shim
implements LangGraph's `stream_events` (v3) and `astream_events` (v2). The Rust crate does **not**: it
has no event bus, no `stream_events`, and no `Stream` type. The Rust equivalent is a filtered sink over
`StreamChunk`, described below rather than invented.

## What event streaming means here

A run object is a fan-out of one run: each projection has its own queue, and reading one does not
consume another. In the Rust crate the same run is a sequence of chunks, and a projection is code.

<figure class="dg">
--8<-- "snippets/diagrams/events-shapes.svg"
<figcaption><strong>Figure 1.</strong> The Python shim exposes a run object with projections plus the LangChain-style event iterator; the Rust crate exposes chunks and modes only.</figcaption>
</figure>

The left lane is the Python surface: `stream_events` returns a context manager whose attributes are
queues, and `astream_events` returns the older `on_chain_*` dictionaries. The right lane is the Rust
surface: one call with a sink, and a `match` on the chunk variant. The rose card names the gap that the
next sections work around.

## The run object (Python)

`stream_events` returns a context manager. The run has not started when the object is created; it runs
while a projection is consumed, and the context manager closes it.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()

with app.stream_events({"n": 0}, version="v3") as run:
    print([state["n"] for state in run.values])   # [0, 1]
    print(run.output)                             # {'n': 1}
    print(run.interrupted)                        # False
```

`run.output` is the final state — the same object `invoke` would return. `run.values` yields the state
after each super-step, starting with the input, exactly like `stream_mode="values"`.

Each projection is **single-consumer**. Iterating `run.values` twice raises
`RuntimeError: StreamChannel already has a subscriber; use .tee(n) for fan-out.` A caller that needs
two readers must build one loop and hand each value to both consumers, or tee the underlying channel.

| Projection | Yields | Verified for |
|---|---|---|
| `run.values` | The state after each super-step | A finished run |
| `run.messages` | Message chunks as a model streams them | Model or `message()` output |
| `run.subgraphs` | Child runs, namespaced by the subgraph path | Nested graphs |
| `run.interrupts`, `run.interrupted` | Interrupt payloads, and whether the run paused | A paused run |
| `run.output` | The final state | Any run that produced one |
| `run.lifecycle` | Lifecycle records | Reserved; empty for the runs above |

## Interrupts as data

A paused run is not an exception here: the projections are consumed, then `run.interrupts` is read. A
run that pauses before finishing may have no value snapshots at all, so the interrupt list and the
output are the useful fields.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "events"}}

with app.stream_events({"answer": ""}, config, version="v3") as run:
    print(run.interrupted)                 # True
    print(run.interrupts[0].value)         # approve?
    print(run.output)                      # {'answer': ''} — the last known state
```

Resuming is a new call on the same thread: `stream_events(Command(resume=...), config, version="v3")`
reports the state before and after the resumed step, and its `run.output` is the final state. The
answer itself is consumed by the node, not by the run object.

## LangChain-style events (Python)

`astream_events(version="v2")` yields the classic `on_chain_start` / `on_chain_stream` / `on_chain_end`
dictionaries. It exists for integrations that already consume that shape, not as a second state API.

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

async def main():
    names = []
    async for event in app.astream_events({"n": 0}, version="v2"):
        names.append(event["event"])
    return names

print(asyncio.run(main())[:3])      # ['on_chain_start', 'on_chain_start', 'on_chain_stream']
```

The event dictionaries carry `name`, `data` and `metadata`, mirroring LangChain's callback protocol.
The stream is a single iterator, consumed in order, which is why v2 events live on the async method
only: `stream_events(version="v2")` raises `NotImplementedError` with the message that the sync call
supports `version='v3'` and that `astream_events` covers the older versions.

## The Rust equivalent

The Rust crate has eight `StreamMode` values and eleven `StreamChunk` variants, and nothing that
resembles `stream_events`. A projection is written by matching on the chunk and accumulating what the
consumer needs; `stream_modes_with` keeps the sink from seeing modes it did not ask for.

```rust
// excerpt: examples/streaming/native_demo.rs
let chunks = graph
    .stream(&DemoState::default(), &RunConfig::new())
    .expect("graph streams");
let updates: Vec<Value> = chunks
    .iter()
    .filter_map(|chunk| match chunk {
        StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
        _ => None,
    })
    .collect();
```

Mapping the Python projections onto that shape:

| Python | Rust equivalent | Verified shape |
|---|---|---|
| `run.values` | Collect `StreamChunk::Values` | `Values { step, values }` |
| `run.messages` | Collect `StreamChunk::Message` | `Message { node, message, metadata }` |
| `run.interrupts` | Collect `StreamChunk::Interrupt` | `Interrupt { node, id, value, … }` |
| `run.subgraphs` | `stream_subgraphs(true)` and match `StreamChunk::Subgraph` | `Subgraph { namespace, chunk }` |
| `run.output` | The return value of the run | `invoke` / `stream_with` return `S` |
| `run.lifecycle` | None | No lifecycle stream in the crate |

`StreamChunk::Usage` and `StreamChunk::Interrupt` have no mode of their own and are forwarded even when
a mode list is given, which is why an interrupt reaches a filtered sink. Everything else is filtered by
`matches_modes`.

## Choosing an API

| Need | API | Choose when |
|---|---|---|
| Read state snapshots and the final value | `stream_events` (Python, v3) | The consumer thinks in "the run", not in modes |
| Consume one projection per reader | `stream_events` (Python, v3) | A UI panel needs messages while another needs state |
| Reuse an existing LangChain event consumer | `astream_events` (Python, v2) | The integration already handles `on_chain_*` |
| Write Rust without an event bus | `stream_modes_with` + `match` | The crate is used directly |
| Only the final state | `invoke` | Nothing has to be observed mid-run |

A Python program that needs both a run object and raw modes can call `stream_events` and read
`run.values`; the modes are then an implementation detail. A Rust program builds the projection it
needs, because there is no object to ask for one.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `StreamChannel already has a subscriber` | The same projection was iterated twice | Keep one loop, or tee the channel |
| A paused run has empty `run.values` | The run never completed a step | Read `run.interrupts` and `run.output` |
| `version="v2"` raises `NotImplementedError` | The synchronous run object is v3 only | Use `astream_events` for v2 shapes |
| Rust has no `stream_events` | The crate has no event bus or `Stream` type | Filter `StreamChunk` values in a sink |
| Rust `Subgraph` chunks never appear | `stream_subgraphs` defaults to false | Enable it on the run config |
| Interrupt chunks are missing from a filtered sink | Interrupts have no mode | They are forwarded regardless of the mode list |
| `astream_events` needs an event loop | It is async-only | Drive it with `asyncio.run` or an async node |

## Next steps

- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
- [Subgraphs](subgraphs.md) — Use a compiled graph as a node, with its own namespace
