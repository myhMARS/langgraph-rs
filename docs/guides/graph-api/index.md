# Graph API overview

<p class="subtitle">Model a workflow as state, nodes and edges.</p>

The Graph API models a workflow as a graph: **state** is a set of channels, **nodes** are functions
that read it and return writes, and **edges** decide what runs next. It fits workflows that need
explicit shared state and a visible control flow.

## The pieces of a graph

A graph is four declarations and one call: channels with merge rules, node functions, edges between
them, and `compile()` which validates the combination and hands back a runnable graph.

```mermaid
flowchart LR
    channels["state schema<br/>channel to merge rule"] --> builder["StateGraph<br/>add_node / add_edge"]
    nodes["node functions<br/>state to writes"] --> builder
    edges["edges<br/>static and conditional"] --> builder
    builder --> compile["compile()<br/>validate and freeze"]
    compile --> runnable["a compiled graph<br/>invoke / stream / resume"]
```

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

## What `compile()` checks

Compiling is where wiring mistakes surface, before any state is written:

| Mistake | Error |
|---|---|
| No edge leaves `START` | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| A conditional edge's router name is not in the `path_map` | `RuntimeError: invalid route from ...: router returned ... which is not present in the path map` |
| A channel written twice in one super-step without a reducer | `InvalidUpdateError` at run time |

`compile()` also freezes the graph: nodes and edges can no longer be added afterwards.

## How one super-step runs

1. The scheduler takes the tasks queued for this step.
2. Each task runs on its own; a node receives the state, returns writes.
3. When every task of the step has returned, the writes are merged through the channel reducers.
4. The checkpoint is written (with a checkpointer).
5. The edges of the nodes that ran decide the next step.

Nothing is visible between steps 2 and 3: a node never sees a half-applied step. That is also the
boundary `interrupt()`, cooperative stop and every stream mode report on.

## Next steps

- [Build checklist for the Graph API](checklist.md) — The decisions a working graph needs, as a checklist
- [Define and update state](state.md) — Declare channels, reducers, messages and schema layers
- [Build sequences, branches, and loops](control-flow.md) — Sequences, branches, loops and the recursion limit
