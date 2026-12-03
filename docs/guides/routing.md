# Routing

Nodes return writes; something has to decide what runs next. That is the edge layer.

## Static edges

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

## Conditional edges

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

## `Command`: update and jump at once

A node can return a `Command` to write state *and* choose the next node, instead of using an edge:

```python
import langgraph_rs as lg

def start(state):
    return lg.Command(update={"value": 1}, goto="b")

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", start)
graph.add_node("b", lambda state: {"value": state["value"] + 10})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 11}
```

`Command(goto=...)` also accepts a list, and `Command(graph=...)` jumps to a parent graph from inside
a subgraph.

## `Send`: fan out with per-task input

`Send` starts one task per item, each with its own input state — the way to map over a dynamic list.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

The fan-out tasks run in parallel and their writes merge through the reducers, so the order in the
final list is the reducer's order, not the completion order. `stream_mode="tasks"` reports each
task's start and end.

## Unknown destinations

A route to a node that does not exist is dropped: the engine prints a warning on stderr (`routed to
unknown node ...; ignoring it`) and the run finishes with the writes it already has, matching LangGraph.

## Loops and the recursion limit

A graph that routes back to itself is a loop; the engine stops with `GraphRecursionError` once the
step budget is exhausted, reporting the state it reached. Raise the budget per run with
`config["recursion_limit"]`.

## See also

- [Interrupts](interrupts.md) — pausing the run that routing produces.
- [Examples §3 and §7](../examples/index.md) — routing loop and `Send` fan-out.