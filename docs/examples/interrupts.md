# Pause for human input

<p class="subtitle">Pause a run, then resume it with an answer.</p>

The value passed to `interrupt()` lands in `__interrupt__`. On resume, `Command(resume=...)`'s value
is what `interrupt()` returns, and the node **re-runs from the top** — so side effects must be
idempotent.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "ex"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

## The graph

```mermaid
flowchart LR
    start(["START"]) --> draft["draft the reply"]
    draft --> approve["approve<br/>interrupt asks the caller"]
    approve -->|"Command resume yes"| publish["publish"]
    approve -->|"Command resume no"| stop(["END"])
    publish --> stop
```

## What it demonstrates

- `interrupt()` returns its payload to the caller inside `__interrupt__`.
- The run pauses and the thread keeps its checkpoint.
- `Command(resume=...)` makes `interrupt()` return that value — and the node re-runs from the top.

## Variations

Resume with a different value and the state records it instead. Because the node replays, keep its
side effects idempotent: a counter incremented before `interrupt()` is incremented twice.

## Next steps

- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
