# Minimal state graph

<p class="subtitle">The smallest complete graph: START, one node, END.</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## The graph

```mermaid
flowchart LR
    start(["START"]) --> inc["inc<br/>value + 1"]
    inc --> finish(["END"])
```

## What it demonstrates

- One channel (`value`) declared as `last_value`: the newest write wins.
- A node is a plain callable — no decorator, no base class.
- `START` and `END` are the two synthetic nodes every graph has.

## Variations

Change the input to `{"value": 10}` and the result is `{'value': 11}`. Add a second node and an edge
into `END` to see a two-step run: each step is a super-step, and the final print is the merged state.

## Next steps

- [Channels and reducers](channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
