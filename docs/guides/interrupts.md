# Interrupts

<p class="subtitle">Pause inside a node, inspect the state, resume with an answer.</p>

`interrupt()` pauses a run and hands a value to the caller. Resuming passes a value back, which
becomes the return value of `interrupt()` — the node then continues from the **top**, replaying its
own writes.

## The pause and resume round trip

`interrupt()` raises inside the node; the engine checkpoints, returns the payload to the caller, and
continues from the same place when a `Command` carries the answer.

```mermaid
sequenceDiagram
    participant Caller
    participant Engine
    participant Node
    Caller->>Engine: invoke input
    Engine->>Node: run ask
    Node-->>Engine: interrupt approval
    Engine->>Engine: checkpoint, mark paused
    Engine-->>Caller: return the interrupt payload
    Caller->>Engine: invoke Command resume yes
    Engine->>Node: resume ask with yes
    Node-->>Engine: return the node writes
    Engine-->>Caller: final state
```

Without a checkpointer the pause still happens, but the resume raises: there is nowhere to continue
from.

## Requirements

- The graph must be compiled **with a checkpointer**.
- Every run needs `thread_id` in the config: that is where the paused state lives.

## A single interrupt

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

What happens under the hood:

1. The node calls `interrupt(value)`, which records a pending interrupt and stops the superstep.
2. The engine writes a paused checkpoint (`next` points at the interrupted node) and returns.
3. `Command(resume=…)` resumes: the node runs again, and this time `interrupt()` returns `"yes"`.

Because the node re-runs from the top, **side effects before the interrupt must be idempotent** (or
guarded by state written in a previous superstep).

## Several interrupts in one node

Each `interrupt()` call pauses once; resume values are consumed in call order.

```python
import langgraph_rs as lg

def ask_twice(state):
    first = lg.interrupt("first?")
    second = lg.interrupt("second?")
    return {"log": [first, second]}

graph = lg.StateGraph({"log": "append"})
graph.add_node("n", ask_twice)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "two"}}

app.invoke({"log": []}, config)                  # pauses on "first?"
app.invoke(lg.Command(resume="A"), config)       # pauses on "second?"
print(app.invoke(lg.Command(resume="B"), config))# {'log': ['A', 'B']}
```

## Resuming with an update

`Command` carries both halves: a state patch and the resume value.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value", "note": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "update"}}

app.invoke({"answer": None, "note": None}, config)          # pauses
print(app.invoke(lg.Command(update={"note": "edited"}, resume="yes"), config))
# {'answer': 'yes', 'note': 'edited'}
```

## Interrupts inside a subgraph

An interrupt raised in a subgraph propagates to the parent: the parent's `next` points at the
subgraph node, and resuming the parent with `Command(resume=…)` flows into the child.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)             # pauses
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

## Inspecting a paused run

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "inspect"}}
app.invoke({"answer": None}, config)

snapshot = app.get_state(config)
print(snapshot.next)       # ('ask',) — what would run on resume
print(snapshot.interrupts) # the pending Interrupt objects
print(snapshot.values)     # the state at the pause
```

`snapshot.tasks` lists the paused superstep's tasks, including the siblings that completed before the
interrupt, in declaration order.

## Static breakpoints

`compile(interrupt_before=[...])` / `interrupt_after=[...]` pause without an `interrupt()` call — the
payload is empty and the run stops before or after those nodes.

## Streaming a pause

With `subgraphs=True`, a pause emits two chunks: the inner namespace and the parent. With
`stream_mode="values"` the interrupt is attached to the value chunk.

## Next steps

- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
