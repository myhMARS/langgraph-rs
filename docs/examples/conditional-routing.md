# Conditional routing

<p class="subtitle">A router that sends the run round a loop.</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)
graph.add_conditional_edges(
    "a", lambda state: "stop" if state["n"] >= 2 else "a"
)
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

## The graph

```mermaid
flowchart LR
    start(["START"]) --> step["step<br/>count + 1"]
    step --> route{"count below the limit?"}
    route -- yes --> step
    route -- no --> finish(["END"])
```

## What it demonstrates

- A router reads the state and returns either a node name or `END`.
- The loop takes two super-steps here, because the condition flips after the second increment.
- `stop` is a real node, so the run ends with a normal `END` edge.

## Variations

Raise the threshold to `>= 5` to watch the loop run longer, or return `lg.END` straight from the
router to skip the `stop` node. Returning an empty list stops the run; returning `None` raises
`ValueError`, as in LangGraph.

## Next steps

- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
