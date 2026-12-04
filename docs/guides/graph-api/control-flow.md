# Build sequences, branches, and loops

<p class="subtitle">Sequences, branches, loops and the recursion limit.</p>

Edges decide what runs next: static edges for sequences and fan-out, conditional edges for branches
and loops, and the recursion limit as the loop guard.


Nodes return writes; something has to decide what runs next. That is the edge layer.

### Static edges

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
```

`START` and `END` are sentinels: edges from `START` are entry points (more than one means they run
in parallel), edges to `END` finish the branch.

### Conditional edges

The router is a pure function of the state that returns one destination, a list of destinations
(parallel), or a `Route`/`Send`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)

graph.add_conditional_edges("a", lambda state: "stop" if state["n"] >= 2 else "a")
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

A third argument maps *symbolic* keys to real destinations, which keeps the router free of node
names:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_conditional_edges("a", lambda state: "go_b", {"go_b": "b"})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

A route to a node that does not exist is dropped: the engine prints a warning on stderr (`routed to
unknown node ...; ignoring it`) and the run finishes with the writes it already has, matching
LangGraph.

## The shapes an edge can take

An edge connects two nodes, a conditional edge chooses one of several, and `Send` starts several
copies of the same node with different inputs.

```mermaid
flowchart LR
    subgraph plain["static edge"]
        a1["a"] --> b1["b"]
    end
    subgraph branch["conditional edge"]
        a2["router"] --> b2["b"]
        a2 --> c2["c"]
    end
    subgraph fanout["Send fan-out"]
        a3["dispatch"] --> b3["worker 1"]
        a3 --> c3["worker 2"]
        b3 --> d3["join"]
        c3 --> d3
    end
```

## Fan-out and join

Two edges from `START` schedule two nodes in the same super-step; edges that meet again are a join.
A node with several incoming edges runs **once**, after every parent of that step has written — so it
sees the merged state, not one parent's view of it.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": lambda left, right: left + right})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("join", lambda state: {"seen": ["join"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")
graph.add_edge("b", "join")
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b', 'join']}
```

## Routing from `START`

A conditional edge can leave `START`, which makes the entry point itself dynamic:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "append"})
graph.add_node("x", lambda state: {"kind": ["x"]})
graph.add_node("y", lambda state: {"kind": ["y"]})
graph.add_conditional_edges(lg.START, lambda state: "x", {"x": "x", "y": "y"})
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(graph.compile().invoke({"kind": []}))       # {'kind': ['x']}
```

## The recursion limit

Every run has a step budget: **10007** super-steps by default, the same as LangGraph. A loop that
never ends raises `GraphRecursionError` instead of hanging:

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

try:
    graph.compile().invoke({"n": 0})
except GraphRecursionError as error:
    print("recursion limit hit")            # the message names the limit

```

Per-run budget:

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

try:
    graph.compile().invoke({"n": 0}, {"recursion_limit": 5})
except GraphRecursionError:
    print("stopped at 5 steps")             # raise it for long graphs
```

`compile(recursion_limit=...)` sets the default for every run of that graph.

## When a route is invalid

| Situation | Result |
|---|---|
| Router returns a name missing from `path_map` | `RuntimeError: invalid route from 'a': router returned 'c' which is not present in the path map` |
| Router returns a node that was never added | A warning on stderr, and the run finishes with the writes it already has |
| Router returns `None` | `ValueError: Branch did not return a valid destination`, on both sides |

The `path_map` form is therefore the stricter choice: it catches a typo at the point of the decision
rather than silently ending the run.

## Next steps

- [Use Send and Command](send-command.md) — Route with a state update (`Command`) or fan out with `Send`
- [Configure nodes](nodes.md) — Runtime context, retries, timeouts, error handlers and caching
- [Visualize your graph](visualize.md) — Render the graph as Mermaid, PNG or DOT
