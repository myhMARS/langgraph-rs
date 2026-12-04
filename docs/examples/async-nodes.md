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

## The graph

```mermaid
flowchart TB
    start(["START"]) --> gather["gather"]
    gather --> a["async node a"]
    gather --> b["async node b"]
    a --> join["join"]
    b --> join
    join --> finish(["END"])
```

## What it demonstrates

- An `async def` node is awaited in place; `ainvoke` returns the final state.
- `astream` yields the same chunk shapes as the sync path.
- Concurrency comes from the super-step: independent async nodes run together.

## Variations

Add a second async node with an edge from `START` and both run concurrently. `AsyncStateGraph` is an
extension extra for building graphs off the loop; its `astream` collects rather than streams — see
[Compatibility](../compatibility.md).

## Next steps

- [Stop a run early](cooperative-stop.md) — Stop at a super-step boundary and keep the completed work
- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
