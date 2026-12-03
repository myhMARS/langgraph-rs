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

## Next steps

- [Use `Send` and `Command`](send-command.md) — routing that carries data.
- [Configure nodes](nodes.md) — retries, timeouts and caching.
- [Workflows and agents](../workflows-and-agents.md) — the shapes these edges produce.
