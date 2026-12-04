# Thinking in the Graph API

<p class="subtitle">Five decisions that determine how a graph reads.</p>

Before writing a graph, four decisions determine how the rest of the code looks: what the state is,
how big a node should be, how control flows, and where persistence sits. Getting these right up front
is what keeps a graph readable after the tenth feature.

## The five decisions, in order

Each decision constrains the next one, so the order matters more than the individual choices.

```mermaid
flowchart TB
    d1["1. What has to survive<br/>between steps?"] --> d2["2. One decision<br/>per node"]
    d2 --> d3["3. Static edges,<br/>dynamic routing"]
    d3 --> d4["4. Persistence:<br/>per graph"]
    d4 --> d5["5. Composition:<br/>a subgraph"]
    d5 --> code["write the graph"]
```

## 1. Start from the state, not the nodes

Write down the channels first — the data that has to survive between steps. A node is then a function
from a slice of that state to a write.

```python
import langgraph_rs as lg

state = {
    "question": "last_value",     # set once, read everywhere
    "sources": lambda a, b: a + b,  # appended by parallel retrievers
    "answer": "last_value",       # written once at the end
}
graph = lg.StateGraph(state)
graph.add_node("retrieve", lambda value: {"sources": ["doc-1"]})
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

print(sorted(graph.compile().get_graph().nodes))
# ['__end__', '__start__', 'retrieve']
```

If two nodes write the same channel in one super-step, that channel needs a reducer — deciding it now
is cheaper than finding `InvalidUpdateError` later.

**Rule of thumb:** a channel is something two different nodes both care about. Anything only one node
touches belongs in that node's local variables, not in the state.

## 2. Node size: one decision per node

A node should do one thing that can be named in a sentence ("retrieve", "grade the documents", "call
the model"). That keeps retries meaningful — a retry policy re-runs the whole node, so a node that both
calls a paid API and writes a file will duplicate work on retry.

**Rule of thumb:** a node that needs more than a single-sentence docstring should be split.

## 3. Edges are static, routing is dynamic

Use an edge when the next node is fixed, and a router when it depends on the state. Reaching for
`Command` should be a deliberate choice: it is right when the state update and the jump are the same
decision ("this document is irrelevant, go back to grading").

```python
import langgraph_rs as lg

graph = lg.StateGraph({"tries": "last_value", "done": "last_value"})
graph.add_node("work", lambda state: {"tries": state["tries"] + 1})
graph.add_node("give_up", lambda state: {"done": True})
graph.add_edge(lg.START, "work")
graph.add_conditional_edges(
    "work",
    lambda state: "give_up" if state["tries"] >= 2 else "work",
    {"work": "work", "give_up": "give_up"},
)
graph.add_edge("give_up", lg.END)

print(graph.compile().invoke({"tries": 0, "done": False}))   # {'tries': 2, 'done': True}
```

Loops are fine; a router that can only reach itself needs a condition that eventually fails, and the
recursion limit as a backstop.

## 4. Persistence: decide per graph, not per node

Compile with a checkpointer when a run must be resumable, inspectable or interruptible; skip it when
the graph is a pure function. Adding it later changes no node: the state is unchanged, only written
down.

```python
import langgraph_rs as lg

def build(checkpointer=None):
    graph = lg.StateGraph({"n": "last_value"})
    graph.add_node("bump", lambda state: {"n": state["n"] + 1})
    graph.add_edge(lg.START, "bump")
    graph.add_edge("bump", lg.END)
    return graph.compile(checkpointer=checkpointer)

pure = build()
config = {"configurable": {"thread_id": "t1"}}
saved = build(lg.InMemorySaver())

print(pure.invoke({"n": 0})["n"])                      # 1
print(saved.invoke({"n": 0}, config)["n"])             # 1
print(saved.get_state(config).values)                  # {'n': 1}
```

## 5. Subgraphs are the composition boundary

When a sub-flow needs its own state (a different schema, its own checkpoints, its own reuse), make it
a compiled graph and add it as a node. Do not flatten it into the parent's channels — that is how a
graph becomes impossible to read.

## Checklist before you write code

- [ ] The channels are listed, each with an owner or a reducer.
- [ ] Every node has a one-sentence job.
- [ ] Every branch is either an edge (static) or a router (dynamic), and every loop can end.
- [ ] Fan-out uses `Send` when the number of tasks is dynamic.
- [ ] The checkpointer decision is made once, at `compile()`.
- [ ] Anything reused is a subgraph, not a copy.

## Next steps

- [Graph API](graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](graph-api/checklist.md) — The decisions a working graph needs, as a checklist
- [Define and update state](graph-api/state.md) — Declare channels, reducers, messages and schema layers
