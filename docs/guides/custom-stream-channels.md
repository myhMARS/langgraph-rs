# Custom stream channels

<p class="subtitle">Progress and partial results that stay out of the state.</p>

A UI often needs data that is not part of the graph state: a progress note, a partial document, a
citation as soon as it is found. `stream_mode="custom"` carries exactly that, and nothing in the state
changes.

## From a node to a subscriber

A node writes a value with `get_stream_writer()`; the consumer reads it from `stream_mode="custom"`
while the node is still running.

```mermaid
sequenceDiagram
    participant Node
    participant Engine
    participant Consumer
    Node->>Engine: writer progress half done
    Engine-->>Consumer: custom chunk, still running
    Node->>Engine: return the node writes
    Engine-->>Consumer: values chunk after the step
```

The custom lane carries progress only: nothing a node writes there reaches the state or a checkpoint.

## Writing to the channel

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

## Named channels on top of one stream

The runtime has a single custom lane, so a name in the payload is what separates channels for the
client. A dict with a stable key is enough:

| Payload | Client side |
|---|---|
| `{"channel": "status", ...}` | Progress indicator |
| `{"channel": "document", ...}` | Incremental results list |
| `{"channel": "citation", ...}` | Sources panel |

The client filters on `channel`; the graph does not need to know who is listening.

## Combining with the other modes

Custom chunks are usually consumed together with `values` (final state) and `tasks` (step status). Pass
a list of modes and each chunk arrives as a `(mode, payload)` pair:

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def step(state):
    get_stream_writer()({"channel": "status", "stage": "halfway"})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)

for mode, payload in graph.compile().stream({"n": 0}, stream_mode=["custom", "values"]):
    print(mode, payload)
```

## What a frontend package would add

LangGraph's React SDK exposes `useStream`, `useExtension` and `useChannel` over this same stream. This
repository ships no JavaScript package, so a browser client reads the HTTP stream directly
([Frontend integration](frontend.md)) and dispatches on `channel`.

## Next steps

- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
