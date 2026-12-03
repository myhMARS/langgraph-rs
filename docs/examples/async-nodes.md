# Async nodes

<p class="subtitle">Awaiting nodes and concurrent super-steps.</p>

```python
import asyncio
import langgraph_rs as lg

async def slow(state):
    await asyncio.sleep(0.01)
    return {"value": state["value"] + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("n", slow)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile()
print(asyncio.run(app.ainvoke({"value": 0})))     # {'value': 1}

async def main():
    return [c async for c in app.astream({"value": 0}, stream_mode="updates")]

print(asyncio.run(main()))                        # [{'n': {'value': 1}}]
```

`async` nodes work on `StateGraph`; `AsyncStateGraph` is an extra builder this extension provides
(its `astream` is collected rather than incremental — see [Compatibility](../compatibility.md)).

## Next steps

- [Examples overview](index.md) — the other examples.
