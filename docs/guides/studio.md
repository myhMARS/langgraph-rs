# Studio and Agent Chat UI

<p class="subtitle">Integrating with Studio and chat UIs through the HTTP layer.</p>

LangSmith Studio and Agent Chat UI are front ends for the LangGraph Server API: an **assistant** names the graph
to run, **threads** hold conversations, and **runs** stream the output. This repository ships neither the server
nor a Studio plugin, so the integration point is the HTTP layer between the front end and a compiled graph.

## Where this repository stops

The graph and a client for that API are here; the server that both front ends talk to is not.

<figure class="dg">
--8<-- "snippets/diagrams/studio-boundary.svg"
<figcaption><strong>Figure 1.</strong> Where this repository stops and the application starts: the compiled graph and a client are shipped, while the HTTP server that speaks the LangGraph Server API and the front end itself are not.</figcaption>
</figure>

Reading the diagram left to right: the left panel is what a deployment gets from the package — a runnable graph
and a Python client. The right panel is what the application writes — a server that speaks the API, and the front
end that consumes it. The boundary is the wire protocol, not a plugin: any server that answers the calls a
client makes is compatible, and no part of this package registers anything with Studio.

## What the front end expects

A Studio session or a chat interface works in terms of three objects, and a server has to provide all three.

| Object | What it carries | Who provides it |
|---|---|---|
| Assistant | A graph the server can run, addressed by an id | The application; the package has no registry |
| Thread | A conversation: a thread id, its state and its history | The application, backed by a checkpointer |
| Run | One execution of an assistant on a thread, streamed | The application, backed by `stream` or `stream_live` |
| Stream events | `values`, `updates`, `messages`, `custom`, `tasks` and the rest | The runtime produces them; the server forwards them |

The runtime side of that table exists: every mode a UI subscribes to is a `StreamMode`, and a paused run is a
checkpoint plus an `Interrupt`. The assistant registry and the thread endpoints are application code.

## The client side: RemoteGraph

`langgraph_rs.pregel.remote.RemoteGraph` is the client half of the API. It calls a deployment through
`langgraph_sdk`, so a graph that already runs behind a compatible server is usable from Python.

```python
from langgraph_rs.pregel.remote import RemoteGraph

# `langgraph_sdk` is an optional dependency. Injecting the clients is how the test
# suite drives this class, and it is the only form that runs without the SDK installed.
remote = RemoteGraph("assistant", client=object(), sync_client=object())
print(remote.assistant_id)      # the graph the server is asked to run
print(remote.name)
```

With a deployment in front of the graph, the same object takes the URL and builds both clients itself. The SDK
is an optional dependency, so the construction is guarded here.

```python
from langgraph_rs.pregel.remote import RemoteGraph

try:
    remote = RemoteGraph("assistant", url="http://127.0.0.1:8123")
    print(remote.assistant_id)
except ImportError as error:
    print(error)      # langgraph_sdk is not installed
```

The calls it makes map onto the SDK one-for-one. `stream` and `invoke` build a run request from the thread id,
the assistant id, the input, a list of modes and the context, and read the result as SDK stream parts;
`get_state`, `update_state` and `bulk_update_state` go through the SDK's thread endpoints with a checkpoint id
when one is given. Stream part names encode the mode and the checkpoint namespace, which is how a chunk is
attributed to a subgraph.

## What a compatible server has to answer

The client makes a small and specific set of calls. A server that answers them is compatible with
`RemoteGraph`, and with any front end that speaks the same API.

| Client call | What the server does | What travels with it |
|---|---|---|
| `runs.stream` | Starts a run for the assistant on the thread and streams parts | The input, the mode list, the context and the subgraph flag |
| `runs.stream` with a checkpoint id | Resumes the run from that checkpoint | The thread id and the checkpoint id together select the state |
| `threads.get_state` | Returns the thread's state, its pending tasks and the interrupts | A checkpoint id when a past state is wanted |
| `threads.get_history` | Returns the thread's checkpoints, newest first | A filter, a `before` cursor and a limit |
| `threads.update_state` | Writes values the way a node would | The values, an optional node name and a checkpoint id |
| `threads.bulk_update_state` | Applies several superstep groups at once | The groups, in order |

Stream part names carry the mode, and a chunk produced inside a subgraph carries the checkpoint namespace after
the mode, which is how a UI attributes a chunk to a nested graph.

## What is not provided

- No `langgraph dev`-style command and no `langgraph.json` handling; the repository has no CLI for serving a
  graph.
- No Studio plugin, no packaging, and no assistant registry. Studio finds nothing to connect to until a server
  exists.
- No LangSmith client and no tracing exporter ([Observability](observability.md)).
- No authentication, rate limiting or SSE framing for the server side; the standard library handler in
  [Run a local server](local-server.md) shows the shape, not a production server.
- The client is a client: `RemoteGraph` does not start a server, import a graph, or register anything.

## Making a graph reachable

1. **Pick the assistant id.** One id per graph the deployment serves; the client passes it on every run.
2. **Map the thread id to a checkpointer thread.** The API's thread is the runtime's thread, so a paused run
   resumes when the next request names the same id.
3. **Forward stream parts in the client's shape.** Emit one event per chunk, named with the mode; a subgraph
   chunk carries its namespace in the name.
4. **Expose the interrupt payload.** A paused run answers with the payload, and the resume request carries it
   back as `Command(resume=...)`.
5. **Verify with the client.** `RemoteGraph` against the server is the cheapest compatibility test, and it
   exercises the same calls Studio makes.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Expecting Studio to run the graph itself | Nothing is registered and no server answers | Serve the graph, then point Studio at it |
| An assistant id with no graph behind it | The first run fails on the server side | One id per graph, mapped explicitly |
| A new thread per request | Every run starts a fresh conversation | Keep the thread id with the conversation |
| Forwarding chunks without the mode name | The client cannot route the event | Name each part after its mode |
| Assuming `langgraph_sdk` is installed | Construction with `url=` raises `ImportError` | Declare the dependency, or inject clients |
| Reading the SDK as a wire specification | Undocumented server behaviour is invented | Test with `RemoteGraph`, which is the client half |

## Next steps

- [Functional API](functional-api.md) — Wrap ordinary functions with persistence, interrupts and streaming
- [Async](async.md) — Await async nodes, run supersteps concurrently, and cancel safely
- [Thinking in the Graph API](thinking-in-graph-api.md) — Five decisions that determine how a graph reads
