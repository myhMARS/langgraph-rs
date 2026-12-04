# Run a local server

<p class="subtitle">Exposing a compiled graph over HTTP without a built-in server.</p>

`langgraph_rs` ships no server: a compiled graph is a callable, and exposing it over HTTP is a few
lines of the standard library. That keeps the runtime small, and it means the deployment shape is a
choice rather than a built-in.

## One request, one run

The handler reads the body, calls the graph, and writes the resulting state back. A paused run answers
with the interrupt payload instead.

```mermaid
sequenceDiagram
    participant Client
    participant Handler
    participant Graph
    Client->>Handler: POST message and thread_id
    Handler->>Graph: invoke input with thread config
    alt run finishes
        Graph-->>Handler: final state
        Handler-->>Client: 200 with the state
    else the node interrupted
        Graph-->>Handler: interrupt payload
        Handler-->>Client: 200 with the payload
        Client->>Handler: POST resume answer
        Handler->>Graph: invoke Command resume
        Graph-->>Handler: final state
        Handler-->>Client: 200 with the state
    end
```

## Expose a graph over HTTP

`BaseHTTPRequestHandler` is enough for a local endpoint: read the JSON body, call `invoke`, write the
state back.

```python
import json
from http.server import BaseHTTPRequestHandler

import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("increment", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)
app = graph.compile()


class GraphHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length) or b"{}")
        body = json.dumps(app.invoke(payload)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()
```

Serving it is two more lines:

```python { .docs-fragment }
from http.server import HTTPServer

HTTPServer(("127.0.0.1", 8000), GraphHandler).serve_forever()
```

## Points that matter for a local server

- **Compile once.** Build the graph at import time, not per request; compiling per request re-opens the
  checkpointer and discards the work.
- **Pass a thread id.** With a checkpointer, every request needs `{"configurable": {"thread_id": ...}}`
  or it starts from scratch. Without one, `interrupt()` has nowhere to resume from.
- **One request per thread.** `ThreadingHTTPServer` from the standard library handles concurrent
  requests; the engine itself runs one graph per call.
- **Validate at the edge.** The engine reports bad input as exceptions (`InvalidUpdateError`,
  `ValueError`); translate them into 4xx responses in the handler rather than letting them escape.

## Pausing across requests

A graph that calls `interrupt()` returns the payload instead of a final state; the client resumes by
posting `Command(resume=...)`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "http-1"}}

paused = app.invoke({"answer": None}, config)
print(paused["__interrupt__"][0].value)      # approve?
print(app.invoke(lg.Command(resume="yes"), config))     # {'answer': 'yes'}
```

The same handler serves both calls: the resume request carries `{"resume": "yes"}` in the body, which
the handler turns into `Command(resume=...)`.

## Next steps

- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
