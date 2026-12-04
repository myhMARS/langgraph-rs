# Streaming

<p class="subtitle">Stream state updates, custom events, model tokens and tool calls.</p>

`invoke` returns the final state; `stream` returns a sequence of chunks as the run proceeds, which is
also the way to observe work before a pause.

## One run, several streams

Each mode is a different projection of the same super-steps: state, writes, tokens, custom events or
task bookkeeping.

```mermaid
flowchart LR
    run["one run"] --> values["values<br/>state after each step"]
    run --> updates["updates<br/>the writes of each node"]
    run --> messages["messages<br/>model tokens"]
    run --> custom["custom<br/>whatever a node writes"]
    run --> tasks["tasks<br/>start and end records"]
    run --> debug["debug / checkpoints<br/>engine bookkeeping"]
    values --> ui["a consumer"]
    updates --> ui
    messages --> ui
    custom --> ui
```

Passing a list of modes turns every chunk into a `mode, payload` pair.

## Modes

| `stream_mode` | Chunk |
|---|---|
| `"values"` | the full state after each superstep |
| `"updates"` | `{node: writes}` for each node that wrote |
| `"custom"` | whatever a node emitted with `custom(...)` |
| `"messages"` | model tokens, as `(chunk, metadata)` |
| `"debug"` | checkpoint / task / task-result records |
| `"tasks"` | task start and end |
| `"checkpoints"` | a chunk per checkpoint |
| `"tools"` | tool-call events: `tool-started`, `tool-output-delta`, `tool-finished`, `tool-error` |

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

## Several modes at once

Pass a list: every chunk becomes a `(mode, payload)` pair — even when the list has a single entry.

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
# ('values', {'value': 0})
# ('updates', {'a': {'value': 1}})
```

## Custom events

```python
import langgraph_rs as lg

def emit(state):
    lg.custom({"progress": 0.5})
    return {"x": 1}

graph = lg.StateGraph({"x": "last_value"})
graph.add_node("n", emit)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

print(list(graph.compile().stream({"x": 0}, stream_mode="custom")))
# [{'progress': 0.5}]
```

Outside a node's arguments, the writer is also reachable as `lg.get_stream_writer()`.

## Subgraph namespaces

`subgraphs=True` reports every chunk as `(namespace, payload)`; the top level uses the empty
namespace, nested graphs use `("sub:<uuid>",)`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for namespace, payload in app.stream({"value": 0}, stream_mode="updates", subgraphs=True):
    print(namespace, payload)
# ('a',) 0 — the top level uses the empty namespace
# () {'a': {'value': 1}, 'b': {'value': 2}}
```

## Chunk timing

Chunks are delivered as each superstep finishes, not after the whole run — a slow node shows up as
a late chunk, not as silence followed by everything at once.

## Async

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

async def main():
    async for chunk in app.astream({"value": 0}, stream_mode="updates"):
        print(chunk)

asyncio.run(main())
```

`astream` accepts the same modes. See [Async](async.md) for the one exception
(`AsyncStateGraph.astream` is collected).

## The v2 event API

`app.astream_events(input, version="v2")` is an async iterator over the LangChain-style event
stream (`on_chain_start`, `on_chain_stream`, `on_chain_end`, …) for callers that consume events
rather than state.

## Next steps

- [Event streaming](event-streaming.md) — A run object with typed projections instead of raw chunks
- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
