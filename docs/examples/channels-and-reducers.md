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

## Next steps

- [Examples overview](index.md) — the other examples.
