# Frontend integration

<p class="subtitle">The stream modes a user interface subscribes to.</p>

A UI needs four things from a graph: which step is running, the tokens as they arrive, any progress a
node wants to report, and the final state. The runtime exposes all four as stream modes, so a frontend
is a consumer of `stream` or `stream_events`, not a separate protocol.

## What a browser subscribes to

A UI reads one stream and dispatches on the chunk type: state for history, tokens for the transcript,
`custom` for progress, and a `values` chunk carrying `__interrupt__` for an approval prompt.

```mermaid
flowchart LR
    pipeline["the running graph"] --> stream["one HTTP stream"]
    stream --> ui{"chunk type"}
    ui -->|values| history["render the state"]
    ui -->|messages| chat["append the tokens"]
    ui -->|custom| progress["show progress"]
    ui -->|"values with __interrupt__"| prompt["ask the user"]
```

## What each stream mode is for

| UI element | Stream mode | Payload |
|---|---|---|
| Step indicator | `tasks` | task start and end, with the node name |
| Chat text | `messages` | model chunks as they are produced |
| Progress notes | `custom` | whatever a node writes |
| Final state | `values` | the state after each super-step |
| Approval prompt | `interrupts` on a `values` chunk | the `Interrupt` payload |

## Custom progress from a node

`get_stream_writer()` returns a writer bound to the current run; anything written appears as a
`custom` chunk while the node is still running.

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def retrieve(state):
    writer = get_stream_writer()
    writer({"stage": "searching", "query": state["query"]})
    return {"documents": ["doc-1"]}

graph = lg.StateGraph({"query": "last_value", "documents": "last_value"})
graph.add_node("retrieve", retrieve)
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

app = graph.compile()
print(list(app.stream({"query": "rust", "documents": []}, stream_mode="custom")))
# [{'stage': 'searching', 'query': 'rust'}]
print(app.invoke({"query": "rust", "documents": []})["documents"])   # ['doc-1']
```

## Step status

`stream_mode="tasks"` reports a start and an end per task, which is what a progress list needs.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="tasks"):
    print(chunk["name"], "error" in chunk, "result" in chunk)
```

Each chunk carries `name`, plus `input`/`triggers` at the start and `result`/`error` at the end.

## Typed projections instead of raw chunks

`stream_events` gives the same run as projections, which is usually what a component subscribes to:
`run.messages` for the transcript, `run.values` for the state, `run.tool_calls` with a transformer
([Event streaming](event-streaming.md)).

## Talking to a deployed graph

`RemoteGraph` calls a graph that already runs behind the LangGraph Server API, so a UI can use the same
client either way:

```python { .docs-fragment }
from langgraph_rs.pregel.remote import RemoteGraph

graph = RemoteGraph("assistant", url="http://127.0.0.1:8000")
```

It needs a server that speaks that protocol; the extension does not ship one. Serving a graph is covered
in [Run a local server](local-server.md); the request and response shapes must match what the client
expects.

## Next steps

- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
- [Deployment](deployment.md) — Building and distributing the native extension
