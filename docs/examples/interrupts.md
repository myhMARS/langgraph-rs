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

## Next steps

- [Examples overview](index.md) — the other examples.
