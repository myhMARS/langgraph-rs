# Studio and Agent Chat UI

<p class="subtitle">Integrating with Studio and chat UIs through the HTTP layer.</p>

LangSmith Studio and Agent Chat UI are front ends that speak the LangGraph Server API. This extension
ships neither the server nor a Studio plugin, so the integration point is the same HTTP layer any client
needs ([Run a local server](local-server.md)).

## The shape of the integration

Studio and chat front ends speak the LangGraph Server API; this package supplies the graph, and the
HTTP layer in between is the application's.

```mermaid
flowchart LR
    ui["Studio or a chat UI"] -->|"LangGraph Server API"| server["an HTTP server<br/>the application writes it"]
    server -->|invoke / stream| engine["a compiled graph"]
    engine --> server
    server -->|"JSON state or an SSE stream"| ui
    remote["RemoteGraph"] -.->|same API| server
```

## What a chat UI needs from the graph

A chat interface subscribes to three things:

| Need | Stream mode |
|---|---|
| The assistant's text as it is generated | `messages` |
| The state to render history | `values` |
| An approval step | a `values` chunk carrying `__interrupt__` |

A graph built for this looks like the agent in [Workflows and agents](workflows-and-agents.md): a model
node, a tool node, and a conditional edge back to the model.

## The endpoint contract

A chat client posts a message and reads a stream; the shape is an application decision, as long as the
client and the handler agree. The minimum a handler must do:

1. Accept `{"messages": [...], "thread_id": "..."}`.
2. Call `stream(..., stream_mode=["messages", "values"])` and forward each chunk.
3. Serve a resume request by calling `invoke(Command(resume=...), config)`.

The graph side is the part this library owns; the wire format is the application's choice.

## If you already run LangGraph Server

`RemoteGraph` targets that API, so a Studio or chat deployment can be consumed from Python with the
same calls:

```python { .docs-fragment }
from langgraph_rs.pregel.remote import RemoteGraph

graph = RemoteGraph("assistant", url="http://127.0.0.1:8123")
```

`RemoteGraph` does not start a server and does not register anything with Studio. It is a client.

## What is not provided

- No `langgraph dev`-style command; the CLI in this repository is not part of the package.
- No Studio-specific metadata, and no LangSmith tracing client.
- The `messages` stream mode emits model chunks; token-by-token output needs a graph whose model
  streams.

## Next steps

- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
- [Run a local server](local-server.md) — Exposing a compiled graph over HTTP without a built-in server
