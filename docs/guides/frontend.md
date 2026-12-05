# Frontend integration

<p class="subtitle">The stream modes a user interface subscribes to.</p>

A user interface needs four things from a graph: the state to render a transcript, the text as it arrives, any
progress a node wants to report, and a prompt when the run pauses. The runtime exposes all four as stream
modes, so the frontend is a consumer of one stream rather than a second protocol.

## UI, server and graph

Three hops, and each has one job: the browser renders, the application's HTTP layer forwards, and the graph
produces.

<figure class="dg">
--8<-- "snippets/diagrams/front-ui-graph.svg"
<figcaption><strong>Figure 1.</strong> A browser reads one stream from the application's HTTP layer, which forwards chunks from the compiled graph and keeps the thread id so a later request resumes the same run.</figcaption>
</figure>

The runtime provides the chunks and the pause; it does not provide the socket. `stream()` collects the chunks
of a run, `stream_live()` pushes each one as the engine produces it, and the HTTP layer decides whether that
becomes server-sent events, a chunked response or a WebSocket. The thread id is the only piece of state the
browser has to keep: it is what makes a later request a resume rather than a new conversation.

## What each mode gives the interface

| UI element | Stream mode | Payload |
|---|---|---|
| Transcript | `values` | The merged state after each super-step |
| Node-by-node detail | `updates` | The writes of one node |
| Assistant text | `messages` | Model chunks as they are produced |
| Progress note | `custom` | Whatever a node writes |
| Step indicator | `tasks` | Task start and end, with the node name |
| Approval prompt | `values` or `updates` | A chunk carrying `__interrupt__` |
| Tool activity | `tools` | Tool started, output delta, finished, error |

More than one mode can be requested at once; the stream then yields `(mode, chunk)` pairs, which is what a
dispatcher in the browser usually wants.

## Custom progress from a node

`get_stream_writer()` returns a writer bound to the current run. Anything written through it appears as a
`custom` chunk while the node is still running, which is how a long retrieval step reports what it is doing.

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
# [{'query': 'rust', 'stage': 'searching'}]
print(app.invoke({"query": "rust", "documents": []})["documents"])   # ['doc-1']
```

The writer is only valid inside a node. Outside one, the call raises `RuntimeError: custom() can only be
called from inside a running graph node`.

## Step status

`tasks` reports a start and an end per task, which is what a progress list needs. A start carries the node
name, its input and its triggers; an end carries the result, the error and any interrupts.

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
    print(chunk["name"], "result" in chunk, "error" in chunk)
# a False False
# a True True
# b False False
# b True True
```

The first line of each pair is the start, the second the end; a UI that renders a spinner keys on the pair
being complete rather than on the node name.

## The approval prompt

When a node calls `interrupt()`, the last `values` chunk of the run carries an `__interrupt__` key holding a
tuple of `Interrupt` objects. That is the signal to render an approval control.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "ui-1"}}

for chunk in app.stream({"answer": None}, config, stream_mode="values"):
    print(sorted(chunk))          # ['answer'] then ['__interrupt__', 'answer']

prompt = app.invoke({"answer": None}, config)["__interrupt__"][0]
print(prompt.value, prompt.id)     # approve? <a stable id>
```

The `id` is stable for one interrupt, so a client can key the answer by it: `Command(resume={id: value})` is
accepted, which is how a run that paused on several interrupts at once is answered one by one. The resume is a
second request on the same thread.

## Typed projections

`stream_events` is the same run expressed as projections instead of raw chunks. `run.values` reads like a live
list of states, `run.interrupted` becomes true once the run pauses, and `run.interrupts` holds the payloads.

```python
import langgraph_rs as lg
from langgraph_rs.stream import TasksTransformer

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
run = app.stream_events({"n": 0})
print(list(run.values))        # [{'n': 0}, {'n': 1}]
print(run.output)              # {'n': 1}

detailed = app.stream_events({"n": 0}, transformers=[TasksTransformer])
print(sorted(detailed.extensions))       # values, messages, lifecycle, subgraphs, tasks
for task in detailed.extensions["tasks"]:
    print(task["name"], "result" in task)
```

`values`, `messages`, `lifecycle` and `subgraphs` are registered by default; the capture projections —
`updates`, `custom`, `tasks`, `checkpoints`, `debug` — are opt-in through `transformers=`, and appear under
`run.extensions`. `run.messages` is empty for a graph whose nodes do not emit model chunks.

## What the interface still has to do

- **Choose the wire format.** The runtime pushes chunks to a callback; turning that into SSE or a WebSocket is
  the application's code ([Run a local server](local-server.md)).
- **Keep the thread id.** A reload that loses it starts a new conversation, and the paused run cannot be
  resumed.
- **Project the interrupt.** `Interrupt` is not JSON-serialisable by the standard encoder; send `value`, `id`
  and `node`.
- **Handle a closed stream.** Dropping the connection closes the generator, which drains the run at the next
  boundary ([Cooperative stop](cooperative-stop.md)).

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Rendering `values` as deltas | Each chunk is the whole state, so the transcript doubles | Diff against the previous chunk |
| Waiting for a `messages` chunk from a silent graph | Nothing arrives | Use `values` for state and `messages` only with a streaming model |
| Treating `__interrupt__` as state | It is a tuple of `Interrupt`, not a channel | Read it, then drop it before rendering |
| One thread id for every browser tab | Two tabs resume each other | One thread id per conversation |
| Sending the interrupt object over the wire | `TypeError` during encoding | Send `value`, `id` and `node` |
| Ignoring the mode prefix | A multi-mode stream yields tuples | Dispatch on `(mode, chunk)` |

## Next steps

- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
- [Functional API](functional-api.md) — Wrap ordinary functions with persistence, interrupts and streaming
- [Async](async.md) — Await async nodes, run supersteps concurrently, and cancel safely
