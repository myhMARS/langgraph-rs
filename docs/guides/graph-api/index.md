# Graph API overview

<p class="subtitle">Model a workflow as state, nodes and edges.</p>

The Graph API models a workflow as a graph: **state** is a set of channels, **nodes** are functions
that read it and return writes, and **edges** decide what runs next. Use it when you want explicit
shared state and a visible control flow.

## Graphs and super-steps

Execution moves in **super-steps**: every node scheduled in a step runs, its writes merge into the
state, and only then do the edges decide the next step. Nodes in one super-step run in parallel;
nodes in sequence take separate super-steps. The run ends when no node is scheduled.

That boundary is also what gets checkpointed, streamed and interrupted — so "pausing between
super-steps" is the same thing as "after the nodes of one step have merged".

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## The pieces

| Piece | Page |
|---|---|
| State: channels, reducers, messages, input/output layers | [Define and update state](state.md) |
| Edges: sequences, branches, loops and the recursion limit | [Build sequences, branches, and loops](control-flow.md) |
| `Command` and `Send`: routing that carries an update or a per-task input | [Use `Send` and `Command`](send-command.md) |
| Nodes: retries, timeouts, error handlers, caching and metadata | [Configure nodes](nodes.md) |

## Entry points

Edges from `START` are the entry points: one makes a single-entry graph, several run those nodes in
parallel on the first super-step. `add_conditional_edges(START, router)` picks the entry at runtime.

`END` finishes a branch; when every branch reached it, the run is over.

## Next steps

- [Define and update state](state.md) — start with the shape of the state.
- [Workflows and agents](../workflows-and-agents.md) — the six shapes these primitives build.
- [Build sequences, branches, and loops](control-flow.md) — then the control flow.
- [Persistence](../persistence/index.md) — checkpoint what each super-step produced.