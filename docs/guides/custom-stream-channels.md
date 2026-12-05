# Custom stream channels

<p class="subtitle">Progress and partial results that stay out of the state.</p>

A UI often needs data that is not part of the graph state: a progress note, a partial document, a
citation as soon as it is found. `stream_mode="custom"` carries exactly that, and nothing in the state
changes. A custom value is a chunk that a node emits while it runs; it is never merged into a channel,
never written to a checkpoint and never returned by `invoke`.

That property is the point. A progress percentage does not belong in the state because it would differ
on every replay, bloat the checkpoint and show up in every `values` snapshot. The custom lane keeps it
out of the durable record while still delivering it to the consumer that asked for it.

## The custom lane

A node has two outputs: the channel writes it returns, and the chunks it emits while running. Only the
first one reaches the state.

<figure class="dg">
--8<-- "snippets/diagrams/channels-custom.svg"
<figcaption><strong>Figure 1.</strong> One node feeds two lanes: custom chunks go to the consumer directly, while channel writes go through the merge and into the checkpoint.</figcaption>
</figure>

The upper lane is transient. A custom chunk is produced during the node's execution, handed to the
stream sink and forgotten; a run that is resumed does not replay it. The lower lane is durable: the
writes merge through the reducers and become part of the checkpoint that the next invocation restores.
Neither lane can see the other, which is why a custom payload may carry any shape without a schema.

## Writing from a node

`get_stream_writer()` returns a writer bound to the current run. Every call becomes one chunk, in the
order the node writes them.

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def retrieve(state):
    writer = get_stream_writer()
    writer({"channel": "status", "stage": "searching"})
    writer({"channel": "status", "stage": "ranking"})
    return {"documents": ["doc-1", "doc-2"]}

graph = lg.StateGraph({"documents": "last_value"})
graph.add_node("retrieve", retrieve)
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

chunks = list(graph.compile().stream({"documents": []}, stream_mode="custom"))
for chunk in chunks:
    print(chunk["channel"], chunk["stage"])      # status searching, status ranking
```

Two writer calls produce two chunks, and the node's return value is untouched. The same effect is
available through the module-level helper, which is shorter inside a function:

```python
import langgraph_rs as lg

def step(state):
    lg.custom({"channel": "progress", "done": 1, "total": 2})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)

print(list(graph.compile().stream({"n": 0}, stream_mode="custom")))
# [{'channel': 'progress', 'done': 1, 'total': 2}]
```

Both helpers fail outside a running node: the writer needs the current run's context, so calling one
from ordinary code raises instead of silently dropping the value. That failure mode is deliberate — a
chunk emitted where no run exists has no consumer to reach.

## Reading the chunks

`stream_mode="custom"` yields the payloads bare, in emission order. Combined with other modes each
chunk arrives as a `(mode, payload)` pair, so a consumer that also wants the state can dispatch on the
mode.

```python
import langgraph_rs as lg

def step(state):
    lg.custom({"channel": "progress", "done": 1, "total": 2})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)
app = graph.compile()

for mode, payload in app.stream({"n": 0}, stream_mode=["custom", "values"]):
    print(mode, payload)
# values {'n': 0}
# custom {'channel': 'progress', 'done': 1, 'total': 2}
# values {'n': 1}
```

Custom chunks are delivered as the node emits them, not at the end of the super-step, so they are the
one mode that can report progress inside a slow node: a chunk written before a long call reaches the
consumer before that call returns.

## Named channels on one lane

The runtime has a single custom lane. A name in the payload is what separates channels for the client,
and a dict with a stable key is enough:

| Payload | Client side |
|---|---|
| `{"channel": "status", "stage": …}` | Progress indicator |
| `{"channel": "document", "text": …}` | Incremental results list |
| `{"channel": "citation", "source": …}` | Sources panel |

A client filters on `channel`; the graph does not need to know who is listening, and a node may emit
several kinds of message through the same writer. Keeping the envelope small and stable makes that
filtering possible without versioning the payload.

A separate custom channel per concern is not part of the API: there is one `custom` mode, and the
envelope is the multiplexing layer. A consumer that wants typed access builds the envelope once, in
one helper, and every node uses it.

## From Rust

The Rust API exposes the same lane through free functions, and the chunk variant names the emitting
node.

| Item | Signature or shape |
|---|---|
| `custom(value)` | `fn custom(value: impl Serialize) -> Result<()>` |
| `get_stream_writer()` | `fn get_stream_writer() -> impl Fn(Value) -> Result<()> + Clone` |
| `StreamChunk::Custom` | `{ node: String, value: Value }` |
| `StreamMode::Custom` | Reached with `stream_modes_with` or `RunConfig::with_stream_modes` |

Calling `custom` outside a node returns the error `custom() can only be called from inside a running
graph node`, which is the Rust spelling of the same rule the Python helper enforces. The writer is
`Clone` so a node can hand it to a closure that runs inside the same task.

`StreamChunk::Custom` carries the node name, so a sink can attribute progress to a step without
tracking which node is running.

## Choosing what belongs on the custom lane

| Data | Lane | Choose when |
|---|---|---|
| Progress percentage, stage names | Custom | The value is transient and differs per attempt |
| Partial model output | Custom, or `messages` | Text should be rendered as it arrives |
| Retrieved documents | Custom, then state | The UI shows them before the step finishes |
| Tool arguments and results | `tools` | The payload is a tool lifecycle event |
| Anything a later step reads | State | A node must see it on the next super-step |
| Anything a resume must preserve | State | The paused run has to continue with it |

The rule is simple: if a later super-step reads it, it belongs in a channel; if only a human or a UI
reads it while the run is live, the custom lane is cheaper.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| No custom chunks arrive | Only `values` or `updates` was requested | Add `"custom"` to the mode list |
| A value is missing after a resume | Custom chunks are not persisted | Emit it again, or write it into the state |
| The helper raises `custom() can only be called…` | Called outside a node | Emit from inside the node function |
| Chunks arrive after the step | Another mode was interleaved | Read the `(mode, payload)` pair |
| A client cannot tell the kinds apart | Payloads have no stable key | Put `channel` in the envelope |
| One listener consumes another's chunk | The lane is shared | Filter on `channel` in each consumer |
| The state grew with UI data | The data was written to a channel | Move it to the custom lane |

## Next steps

- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
- [Subgraphs](subgraphs.md) — Use a compiled graph as a node, with its own namespace
- [Parallelism](parallelism.md) — Supersteps, fan-out, joins and `Send`
