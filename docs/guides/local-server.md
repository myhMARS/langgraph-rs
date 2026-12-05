# Run a local server

<p class="subtitle">Exposing a compiled graph over HTTP without a built-in server.</p>

`langgraph_rs` ships no server. A compiled graph is a callable, and exposing it over HTTP is a handler that
reads a body, builds a config and calls the graph. The runtime stays small, and the deployment shape becomes
a choice rather than a built-in.

## One request, one run

A request names an input and a thread. The handler turns the thread into a run config, calls the graph with
it, and writes the resulting state back as JSON.

<figure class="dg">
--8<-- "snippets/diagrams/server-request-flow.svg"
<figcaption><strong>Figure 1.</strong> One HTTP request per run: the body carries the input and the thread id, the handler builds the config, the graph reads and writes that thread's checkpoint, and the response carries the state or an interrupt payload.</figcaption>
</figure>

Reading the diagram left to right: the client owns the thread id and sends it on every request, because it is
the only thing that ties two requests to the same run. The handler does no graph work of its own — it
translates JSON into a config and back. The checkpointer is the only component that remembers anything, and
the resume path is a second request on the same thread rather than a second endpoint.

## The handler

The application logic is one function, which keeps it testable without a socket.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"prompt": "last_value", "answer": "last_value"})
graph.add_node("answer", lambda state: {"answer": state["prompt"] + "!"})
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload.get("thread_id", "local")}}
    if "resume" in payload:
        result = app.invoke(lg.Command(resume=payload["resume"]), config)
    else:
        result = app.invoke({"prompt": payload["prompt"], "answer": ""}, config)
    return {key: value for key, value in result.items() if key != "__interrupt__"}


print(handle({"prompt": "why", "thread_id": "http-1"}))     # {'answer': 'why!', 'prompt': 'why'}
```

`BaseHTTPRequestHandler` is enough to put that function behind a port. The class below is complete; the
server is bound to an ephemeral port so the block can run and exit.

```python
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

import langgraph_rs as lg

graph = lg.StateGraph({"prompt": "last_value", "answer": "last_value"})
graph.add_node("answer", lambda state: {"answer": state["prompt"] + "!"})
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload.get("thread_id", "local")}}
    if "resume" in payload:
        result = app.invoke(lg.Command(resume=payload["resume"]), config)
    else:
        result = app.invoke({"prompt": payload["prompt"], "answer": ""}, config)
    return {key: value for key, value in result.items() if key != "__interrupt__"}


class GraphHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length) or b"{}")
        try:
            body = json.dumps(handle(payload)).encode()
            status = 200
        except ValueError as error:
            body = json.dumps({"error": str(error)}).encode()
            status = 400
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


server = HTTPServer(("127.0.0.1", 0), GraphHandler)
print("listening on", server.server_address[1])
server.server_close()
```

In a real process the last three lines become `HTTPServer(("127.0.0.1", 8000), GraphHandler).serve_forever()`.
`ThreadingHTTPServer` from the same module serves concurrent requests; each request still runs its own graph
call.

## The wire shape

| Field | Direction | Meaning |
|---|---|---|
| `prompt` | request | The channel the node reads |
| `thread_id` | request | The thread the run reads and writes; required when a checkpointer is attached |
| `resume` | request | The answer for a paused `interrupt()`; its presence selects the resume path |
| `answer` | response | The state after the run, channel by channel |
| `error` | response | A message for a 4xx response, produced by the handler |

The interrupt payload needs one decision. `json.dumps` cannot serialise an `Interrupt` object, so the handler
projects the fields it wants — `value`, `node` and `id` — into the response. A UI that renders an approval
prompt needs `value`; a client that resumes later needs the thread id it already holds.

## Pausing across requests

A graph that calls `interrupt()` returns an interrupt instead of a final state, and the resume is a second
request on the same thread.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload["thread_id"]}}
    if "resume" in payload:
        return app.invoke(lg.Command(resume=payload["resume"]), config)
    return app.invoke({"answer": None}, config)


paused = handle({"thread_id": "http-2"})
print(paused["__interrupt__"][0].value)          # approve?
print(handle({"thread_id": "http-2", "resume": "yes"}))     # {'answer': 'yes'}
```

The second call carries no new input: the checkpoint holds the state, and `Command(resume=...)` supplies the
value the paused node is waiting for. Without a checkpointer the second request would start a fresh run and
pause again.

## When it does not answer

| Symptom | Likely cause | Where to look |
|---|---|---|
| Connection refused | Nothing is bound to the port | The `HTTPServer(...)` line and the printed port |
| The request hangs | The graph is waiting on a node, not on HTTP | A timeout policy on the node, or a drain from another thread |
| 400 with a checkpointer message | No `thread_id` in the config | The request body and `handle` |
| 200 with an empty body | The handler wrote no `Content-Length` | The response headers |
| A second request starts over | A different `thread_id`, or no saver | The config and `app.checkpointer` |
| A dropped connection and a traceback in the log | The node raised and the handler does not catch it | Wrap `app.invoke` and return a 5xx |
| Only one request at a time | `HTTPServer` is single-threaded | `ThreadingHTTPServer`, or a process per worker |

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Compiling the graph per request | The wiring is revalidated on every call | Build and compile at start-up |
| Trusting the body | A missing channel is an `InvalidUpdateError` at run time | Validate the fields before calling the graph |
| Returning the raw interrupt object | `json.dumps` raises `TypeError` | Project `value`, `node` and `id` |
| Serving with no checkpointer | A pause cannot be resumed | Compile with a saver |
| A shared thread id for every client | Two users resume each other's run | One thread id per conversation |
| Catching every exception as 500 | Client mistakes look like server faults | Map validation errors to 4xx |

## Next steps

- [Deployment](deployment.md) — Building and distributing the native extension
- [Observability](observability.md) — Stream modes, checkpoint history and per-node records in Rust
- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
