# Stream a run

<p class="subtitle">The same run seen as values, updates and custom chunks.</p>

A stream turns one invocation into a sequence of chunks, each tagged with the mode that produced it.
The modes are different views of the same run: what a node wrote, the whole state after a super-step,
an event a node emitted on its own, or the scheduling detail behind a task. `invoke` returns the last
of those views and discards the rest.

## The problem

A three-node pipeline is opaque when invoked: only the final state comes back. A progress bar needs the
intermediate writes as they happen, and a user interface needs events that are not part of the state at
all — a percentage, a token, a tool call starting. Both are streams, of different modes.

<figure class="dg">
--8<-- "snippets/diagrams/ex-stream-modes.svg"
<figcaption><strong>Figure 1.</strong> One run seen four ways: an <code>updates</code> chunk per node, a <code>values</code> chunk per super-step, <code>custom</code> events emitted inside a node, and the <code>tasks</code> scheduling detail.</figcaption>
</figure>

The chunk shapes follow from the execution model. A step runs its tasks, merges the writes, and only
then does the next step begin, so `updates` arrives one node at a time while `values` arrives one
super-step at a time and includes the input as its first chunk.

## The program

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "log": "append"})
graph.add_node("a", lambda state: {"value": 1, "log": ["a"]})
graph.add_node("b", lambda state: {"value": 2, "log": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0, "log": []}, stream_mode="updates")))
print(list(app.stream({"value": 0, "log": []}, stream_mode="values")))
print([mode for mode, _ in app.stream({"value": 0, "log": []}, stream_mode=["updates", "values"])])
```

```text
[{'a': {'log': ['a'], 'value': 1}}, {'b': {'log': ['b'], 'value': 2}}]
[{'log': [], 'value': 0}, {'log': ['a'], 'value': 1}, {'log': ['a', 'b'], 'value': 2}]
['values', 'updates', 'values', 'updates', 'values']
```

An `updates` chunk is keyed by node name and holds exactly what that node returned, so `a` reports
`log: ['a']` and not the accumulated list. A `values` chunk is the whole state, which is why the `log`
grows across the three chunks. Passing a list of modes interleaves them, and each item becomes a
`(mode, payload)` pair — the third print keeps only the tags so the order is visible.

## Custom events

Custom mode carries what the state cannot express. A node calls `custom(value)` and the caller receives
that value in order, without it ever becoming part of the state.

```python
import langgraph_rs as lg


def score(state):
    lg.custom({"progress": 0.5})
    return {"value": state["value"] * 2}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("score", score)
graph.add_edge(lg.START, "score")
graph.add_edge("score", lg.END)

print(list(graph.compile().stream({"value": 1}, stream_mode="custom")))
```

```text
[{'progress': 0.5}]
```

A run with no `custom` call yields an empty list in custom mode rather than an error, so a consumer can
subscribe to the mode unconditionally. `message()` is the sibling helper: it emits chunks for model
tokens, which the `messages` mode collects.

## The same graph in Rust

`graph.stream` returns the chunks of the run as a `Vec<StreamChunk>`, and the caller matches on the
variant it wants.

```rust
// examples/streaming/native_demo.rs — the updates stream through the native API.
use langgraph_rs::{
    NodeOutput, RunConfig, START, State, StateGraph, StateSchema, StreamChunk, reducers,
};

fn collect(graph: &langgraph_rs::CompiledGraph<DemoState>) -> Vec<Value> {
    let chunks = graph
        .stream(&DemoState::default(), &RunConfig::new())
        .expect("graph streams");
    chunks
        .into_iter()
        .filter_map(|chunk| match chunk {
            StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
            _ => None,
        })
        .collect()
}
```

Streaming in the native API is pull-style and collected: `stream` returns every chunk, and
`stream_with(sink)` hands them to a closure as they arrive. There is no `impl Stream` and no
`next().await` cursor — the `async` executor exposes the same collect-or-callback pair.

## Why it works

| Mode | One chunk per | Carries |
|---|---|---|
| `values` | Super-step, including the input | The whole state |
| `updates` | Node | Only that node's writes |
| `custom` | `custom(value)` call | The value, outside the state |
| `messages` | `message(value)` call | Model tokens and message deltas |
| `tasks` | Task start and finish | Task id, node, input, result, error |
| `debug` | Scheduling and checkpoint event | The internal payload |
| `checkpoints` | Checkpoint write | The checkpoint id and payload |
| `tools` | Tool event | `tool-started`, `tool-finished`, `tool-error` |

1. `invoke` is the same run with every chunk dropped; the return value is the last `values` chunk.
2. `stream` runs the graph and yields chunks as the steps complete, so the first chunk arrives before
   the last node has run.
3. Selecting one mode filters the stream; selecting a list interleaves the modes in the order the
   events happened.
4. An interrupt has no mode of its own, so it is forwarded in every selection: a consumer that asked only
   for `updates` still receives an `__interrupt__` entry when the run pauses.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| Reading `updates` as the full state | A chunk holds one node's writes, not the merged state | Use `values` for the whole state |
| Forgetting that `values` starts with the input | The first chunk is the seeded state, not a node result | Skip the first chunk, or check its step |
| Selecting several modes and expecting plain payloads | Each item is a `(mode, payload)` pair | Unpack the pair |
| Waiting for `custom` chunks from a graph with no `custom` call | The stream is empty in that mode | Emit the event, or subscribe to another mode |
| Assuming `AsyncStateGraph.astream` is incremental | It collects the chunks of the run | Use `StateGraph` with async nodes for incremental delivery |
| Blocking inside a node to observe progress | Chunks are produced at step boundaries, not during a step | Emit `custom` events from the node |

## Next steps

- [Async nodes](async-nodes.md) — Awaiting nodes and concurrent super-steps
- [Stop a run early](cooperative-stop.md) — Stop at a super-step boundary and keep the completed work
- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
