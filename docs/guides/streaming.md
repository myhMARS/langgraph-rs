# Streaming

<p class="subtitle">Stream state updates, custom events, model tokens and tool calls.</p>

`invoke` returns the final state; `stream` returns a sequence of chunks as the run proceeds, which is
also the way to observe work before a pause. A stream is a projection of the same super-steps: one run
produces state snapshots, per-node writes, model tokens, custom events and task records, and the
caller chooses which of them to consume.

Streaming does not change what the graph does. The same run, the same checkpoints and the same pause
points apply; only the channel that carries the progress changes.

## One run, several projections

Each mode is a different view of the same run: the merged state, the writes, the tokens, the custom
events or the engine's own task bookkeeping.

<figure class="dg">
--8<-- "snippets/diagrams/stream-projections.svg"
<figcaption><strong>Figure 1.</strong> One invocation produces several projections; a chunk belongs to one mode, and asking for several modes tags every chunk with its own.</figcaption>
</figure>

The run card on the left is the only producer. Every mode card is a filter over the chunks the engine
already emits, so asking for two modes does not run the graph twice. When a single mode is requested
the payload arrives bare; when a list is requested each chunk becomes a `(mode, payload)` pair, even if
the list holds one entry.

## The modes and their chunks

| `stream_mode` | Chunk | Use it for |
|---|---|---|
| `"values"` | The full state after each step, starting with the seeded input | Rendering the current state |
| `"updates"` | `{node: writes}` for each node that wrote | A step-by-step log |
| `"custom"` | Whatever a node emitted with `custom(...)` | Progress that is not state |
| `"messages"` | `(message_chunk, metadata)` | Token streaming from a model |
| `"debug"` | `task` and `task_result` records | Engine-level tracing |
| `"tasks"` | A start record and a finish record per task | Concurrency and timing |
| `"checkpoints"` | One record per persisted checkpoint | Coupling progress to ids |
| `"tools"` | `tool-started`, `tool-output-delta`, `tool-finished`, `tool-error` | Tool-call UIs |

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

`values` includes the seeded input, so it has one more chunk than there are super-steps. `updates` has
one chunk per writing node, which makes it the mode that maps directly to what happened in the step.

`debug` needs nothing extra: it yields `{"type": "task" | "task_result", "step": …, "payload": …}`
dictionaries for every task the engine schedules. `checkpoints` does need a checkpointer, because it
reports the persisted record of each step; a streamed run of a graph compiled with a checkpointer
still needs a `thread_id`, like any other run.

## Reading the stream

`stream` is an iterator in the Python API, so a consumer can print, forward or stop early. Stopping
does not corrupt the run: the committed super-steps stay committed, and the rest is abandoned at the
next boundary.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for chunk in app.stream({"value": 0}, stream_mode="updates"):
    for node, writes in chunk.items():
        print(node, writes)          # a {'value': 1}, then b {'value': 2}
```

An async consumer uses `astream` with the same modes:

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile()

async def main():
    seen = []
    async for chunk in app.astream({"value": 0}, stream_mode="updates"):
        seen.append(chunk)
    return seen

print(asyncio.run(main()))       # [{'a': {'value': 1}}]
```

## Combining modes

Passing a list makes every chunk a `(mode, payload)` pair, in the order the engine produced them. The
order interleaves: a `values` chunk for step 1 arrives before the `updates` chunk of step 1 only when
the engine emits it first, so a consumer should dispatch on the mode rather than rely on a fixed
sequence.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for mode, payload in app.stream({"value": 0}, stream_mode=["values", "updates"]):
    print(mode, payload)
# values {'value': 0}
# updates {'a': {'value': 1}}
# values {'value': 1}
# updates {'b': {'value': 2}}
# values {'value': 2}
```

## Push-style streaming

The Python API hands back an iterator, but the engine underneath is push-based, and the Rust API shows
that shape directly: a sink function receives every chunk while the run continues.

<figure class="dg">
--8<-- "snippets/diagrams/stream-push.svg"
<figcaption><strong>Figure 2.</strong> <code>stream()</code> collects the chunks after the run, while <code>stream_with()</code> calls a sink for each chunk as it is produced.</figcaption>
</figure>

```rust
// excerpt: examples/streaming/native_demo.rs
let chunks = graph
    .stream(&DemoState::default(), &RunConfig::new())
    .expect("graph streams");
chunks
    .into_iter()
    .filter_map(|chunk| match chunk {
        StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
        _ => None,
    })
    .collect::<Vec<_>>()
```

`stream` is a thin wrapper: `stream_with(&self, input: &S, config: &RunConfig, sink: F) -> Result<S>`
with `F: FnMut(StreamChunk)` pushes each chunk and returns the final state. `stream_modes_with` adds
the mode filter, so a sink only sees the modes it asked for. There is no `Stream` type and no
`next().await` cursor in the Rust crate — a consumer is a function that is called, which keeps the API
usable from a blocking graph.

Most chunks are delivered at super-step boundaries, so a slow node shows up as a late chunk rather
than as silence followed by everything at once. Custom chunks are the exception: a node that writes
one hands it to the consumer before the node returns.

## Messages and tool events

`stream_mode="messages"` carries model output as `(chunk, metadata)`. A node can emit a message
itself, which is how a non-model node feeds the same projection.

```python
import langgraph_rs as lg

def emit(state):
    lg.message({"content": "halfway"})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("emit", emit)
graph.add_edge(lg.START, "emit")
graph.add_edge("emit", lg.END)

for message, metadata in graph.compile().stream({"n": 0}, stream_mode="messages"):
    print(message.content, metadata["langgraph_node"])   # halfway emit
```

`metadata` names the emitting node (`langgraph_node`) and the step, which is what a chat UI needs to
attach a token to the right bubble. Tool events use `stream_mode="tools"`; `ToolNode` emits
`tool-started`, `tool-finished` and `tool-error` with the call payload, and a failing tool is reported
as an event before the error becomes a message.

## Subgraph namespaces

`subgraphs=True` reports every chunk as `(namespace, payload)`. The top level uses the empty tuple and
a nested graph uses its checkpoint namespace.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

for namespace, payload in outer.compile().stream({"x": 0}, stream_mode="updates", subgraphs=True):
    print(namespace, payload)
# ('sub:…',) {'i': {'x': 1}}
# ()          {'sub': {'x': 1}}
```

Without `subgraphs=True` the child chunks are not forwarded at all; the parent only reports the
subgraph node's own write.

## Choosing a mode

| Need | Mode | Choose when |
|---|---|---|
| Show the current state after every step | `values` | A UI renders the whole state |
| Log which node wrote what | `updates` | Each write should be attributed |
| Stream tokens from a model | `messages` | Latency of the first token matters |
| Show progress that is not state | `custom` | A percentage or a partial document has no channel |
| Correlate chunks with checkpoints | `checkpoints` | Consumers resume or deduplicate by id |
| Debug scheduling | `tasks` or `debug` | The number and timing of tasks is the question |
| Drive a tool-call UI | `tools` | Tool arguments and results are rendered |

Most production consumers ask for two or three modes at once: `messages` for the transcript,
`updates` for the step log and `custom` for progress.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| No chunks are produced | The graph has a checkpointer but the run has no thread | Pass `thread_id` |
| A chunk is a tuple where a dict was expected | A list of modes was requested | Unpack `(mode, payload)` |
| `checkpoints` yields nothing | No checkpointer is configured | Compile with a saver |
| Child chunks never arrive | `subgraphs` defaults to false | Pass `subgraphs=True` |
| Chunks arrive in an unexpected order | Several modes interleave | Dispatch on the mode, not on position |
| A streamed value looks one step behind | `values` reports state after the merge | Read `updates` for the write itself |
| A cancelled stream lost work | Cancellation happens at the next boundary | Commit before cancelling, or resume the thread |

## Next steps

- [Event streaming](event-streaming.md) — A run object with typed projections instead of raw chunks
- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
