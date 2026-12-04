# Event streaming

<p class="subtitle">A run object with typed projections instead of raw chunks.</p>

`stream` delivers raw chunks: one value per stream mode. `stream_events` delivers a **run object**
whose attributes are typed projections over the same run — `run.values`, `run.messages`,
`run.subgraphs`, `run.interrupts`, `run.output`.

## One run, typed projections

`stream_events` returns a run object whose attributes are projections of the same event stream: the
state, the messages, the tool calls, and the lifecycle.

```mermaid
flowchart LR
    run["stream_events(input)"] --> mux["the mux<br/>one channel per event kind"]
    mux --> values["run.values<br/>state snapshots"]
    mux --> messages["run.messages<br/>model and tool messages"]
    mux --> tool["run.tool_calls<br/>a transformer"]
    mux --> life["run.lifecycle<br/>start and end"]
    mux --> ints["run.interrupts<br/>pauses as data"]
```

Consuming one projection does not consume the others: each has its own queue over the same run.

## The run object

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()

with app.stream_events({"n": 0}, version="v3") as run:
    print([state["n"] for state in run.values])   # [0, 1]
    print(run.output)                             # {'n': 1}
    print(run.interrupted)                        # False
```

`stream_events` returns a context manager. Nothing runs until a projection is iterated, and each
projection is **single-consumer** — iterating `run.values` twice raises. Use `run.tee(n)` to fan out to
`n` readers.

| Projection | Yields |
|---|---|
| `run.values` | The state after each super-step |
| `run.messages` | Message tokens as a model streams them |
| `run.subgraphs` | Child runs, namespaced by the subgraph's path |
| `run.lifecycle` | Run lifecycle events (`on_chain_start` / `on_chain_end` shapes) |
| `run.output` | The final state |
| `run.interrupts`, `run.interrupted` | Interrupt payloads, and whether the run paused |

## Interrupts as data

A paused run is not an exception here: iterate the projections, then read `run.interrupts`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "events"}}

with app.stream_events({"answer": ""}, config, version="v3") as run:
    print(run.interrupted)                       # True
    print(run.interrupts[0].value)               # approve?
```

> A resume keeps the collected path: `stream_events(Command(resume=...))` reports the state before
> and after the resumed step, and `run.output` is the final state.

## Tool calls

Register `ToolCallTransformer` to get a `tool_calls` projection — one handle per tool call, with
`tool_name`, `input`, `output` and `completed`.

```python
import langgraph_rs as lg
from langgraph_rs.graph.message import add_messages
from langgraph_rs.prebuilt import ToolCallTransformer, ToolNode
from langchain_core.messages import AIMessage

def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("tools", ToolNode([add]))
graph.add_edge(lg.START, "tools")
graph.add_edge("tools", lg.END)

app = graph.compile()
call = AIMessage(content="", tool_calls=[{"name": "add", "args": {"a": 1, "b": 2}, "id": "c1"}])

with app.stream_events({"messages": [call]}, version="v3", transformers=[ToolCallTransformer]) as run:
    handles = list(run.tool_calls)                     # drain the projection first
    print(handles[0].tool_name, handles[0].output.content)     # add 3
```

## LangChain-style events

`astream_events(version="v2")` yields the classic `on_chain_start` / `on_chain_stream` /
`on_chain_end` dictionaries, for integrations that already consume them:

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

async def main():
    names = []
    async for event in app.astream_events({"n": 0}, version="v2"):
        names.append(event["event"])
    return names

print(asyncio.run(main())[:2])      # ['on_chain_start', 'on_chain_start']
```

## Next steps

- [Custom stream channels](custom-stream-channels.md) — Progress and partial results that stay out of the state
- [Interrupts](interrupts.md) — Pause inside a node, inspect the state, resume with an answer
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
