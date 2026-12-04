# Channels and reducers

<p class="subtitle">How writes merge: last value, custom reducers, defaults.</p>

`"append"` appends each write to a list; a Python function works as a reducer too.

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
print(graph.compile().invoke({"items": ["a"]}))  # {'items': ['a', 'b']}

# The TypedDict + Annotated form works as well
class State(TypedDict, total=False):
    total: Annotated[int, operator.add]

g2 = lg.StateGraph(State)
g2.add_node("n", lambda state: {"total": 5})
g2.add_edge(lg.START, "n")
g2.add_edge("n", lg.END)
print(g2.compile().invoke({"total": 10}))        # {'total': 15}
```

## The graph

```mermaid
flowchart LR
    start(["START"]) --> node["n<br/>returns total 5 and items [x]"]
    node --> merge{"merge per channel"}
    merge -->|total, operator.add| sum["10 + 5 = 15"]
    merge -->|items, append| list["[existing, x]"]
    sum --> finish(["END"])
    list --> finish
```

## What it demonstrates

- `append` is a built-in reducer: a write extends the list instead of replacing it.
- The `TypedDict` + `Annotated[int, operator.add]` form declares a reducer per field.
- A reducer receives the stored value and the new write, and returns the merged value.

## Variations

Pass `{"items": []}` instead and the reducer has nothing to extend. Replace `operator.add` with a
`max` function to keep the largest write instead of the last one — any callable with that signature
works as a reducer.

## Next steps

- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
