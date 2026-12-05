# Thinking in the Graph API

<p class="subtitle">Five decisions that determine how a graph reads.</p>

A graph is decided before it is written. Five choices — what the state is, how large a node is, how
control moves, where persistence sits, and where the composition boundary falls — fix almost everything
about how the finished code reads. They are listed in the order they constrain each other, because a
later choice usually cannot repair an earlier one. This page is the opinionated version of that order;
[Build checklist for the Graph API](graph-api/checklist.md) is the same material as a working list.

## The five decisions, in order

Each decision narrows the next one, so the order matters more than any single answer. The diagram is the
path; the sections below are the arguments for it.

<figure class="dg">
--8<-- "snippets/diagrams/think-decision-path.svg"
<figcaption><strong>Figure 1.</strong> The decision path: state first, then node size, then control flow, then persistence, then composition — and only after those five does the graph get written.</figcaption>
</figure>

Reading the picture in order: the state is chosen first because it decides what every node is allowed to
see. Node size follows, because a node is a slice of that state to a write. Control flow comes third,
because the shape of the edges is a consequence of the channel boundaries. Persistence is fourth,
because it is a property of the whole graph rather than of any node. Composition is last, because a
subgraph is only worth introducing once the parent's state and edges are already settled. The sixth box
is the code, and it is the cheapest part of the sequence.

## 1. Start from the state, not the nodes

The state is the set of channels whose values survive between steps. Writing the channels down first
turns the rest of the design into a filling-in exercise: a node becomes a function from a slice of the
state to a write, and an edge becomes a statement about which write enables which read.

```python
import langgraph_rs as lg

state = {
    "question": "last_value",          # written once, read everywhere
    "sources": lambda a, b: a + b,     # appended by parallel retrievers
    "answer": "last_value",            # written once, at the end
}
graph = lg.StateGraph(state)
graph.add_node("retrieve", lambda value: {"sources": ["doc-1"]})
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

print(sorted(graph.compile().get_graph().nodes))
# ['__end__', '__start__', 'retrieve']
```

The choice of channel policy is a design decision, not a detail. A channel that two nodes can write in
one super-step needs a reducer; a channel that is overwritten needs `last_value`; a channel that only
one node ever touches should not be a channel at all.

**Rule of thumb:** a channel is something two different nodes care about. Anything only one node touches
belongs in that node's local variables.

## 2. Node size: one decision per node

A node should do one thing that can be named in a sentence: retrieve, grade the documents, call the
model, write the file. The sentence is the test — a node that needs two sentences is two nodes.

Size matters because every operational feature attaches to a node as a unit. A retry re-runs the whole
node, so a node that both charges a card and sends an email will send the email twice on the retry. A
cache entry covers the whole node, so a node that mixes a deterministic computation with a timestamped
log line cannot be cached. A timeout cancels the whole node, so a node that must not be interrupted
half-way needs its own boundaries.

**Rule of thumb:** if a retry of the node would repeat a side effect, the side effect belongs in a
different node.

## 3. Edges are static, routing is dynamic

An edge is a fact about the flow; a router is a decision made at run time. Use an edge when the next
node does not depend on the state, and a router when it does. Reaching for `Command` should be
deliberate: it is right when the state update and the jump are one decision ("this document is
irrelevant, go back to grading"), and it is wrong when the two are separable.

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

Two properties are worth holding to. A router stays pure: it reads the state and returns a destination,
and it writes nothing. A loop always has an exit that is reachable from the state, with the recursion
limit as a backstop rather than as the plan.

**Rule of thumb:** if a router can only return the same node, the loop condition is missing.

## 4. Persistence is decided per graph

Compiling with a checkpointer makes a run resumable, inspectable and interruptible. Compiling without
one makes the graph a pure function. The decision belongs to the graph, not to a node: adding a saver
later changes no node, because the state is unchanged and only written down.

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

The one thing persistence does change is the contract at the call site: a graph compiled with a saver
requires a `thread_id`, and a run without one raises instead of guessing a thread.

**Rule of thumb:** if a run must be resumable, inspectable or interruptible, the saver is in from the
first day, not bolted on after the first incident.

## 5. A subgraph is the composition boundary

A subgraph is a compiled graph used as a node. It is the right answer when a sub-flow needs its own
state schema, its own checkpoints, or reuse from a second parent. Flattening that sub-flow into the
parent's channels is how a graph becomes unreadable: the parent grows channels it never reads, and the
sub-flow's invariants stop being expressible.

The boundary has a cost as well. A subgraph adds a namespace, so state inspection has to name it, and a
pause inside it has to be resumed through it. Composition is worth that cost for a reusable or
independently testable piece, not for two nodes that happen to share a prefix.

**Rule of thumb:** anything reused, or anything with a schema of its own, is a subgraph; everything else
stays in the parent.

## The checklist

- [ ] The channels are listed, each with an owner or a reducer.
- [ ] Every node has a one-sentence job, and no node repeats a side effect on retry.
- [ ] Every branch is either an edge (static) or a router (dynamic), and every loop can end.
- [ ] Fan-out uses `Send` when the number of tasks is decided at run time.
- [ ] The checkpointer decision is made once, at `compile()`.
- [ ] Anything reused is a subgraph, not a copy.

## Reading a graph that already exists

The same five decisions can be read off a finished graph, which is the fastest way to find why it is hard
to change. Read the schema first: a channel with more than two writers is a missing abstraction. Read the
nodes next: a node whose body calls three services is a missing boundary. Read the routers: a router that
reads five channels is a decision that has not been named. Read `compile()`: a saver added for one
feature and inherited by every run is a cost nobody chose. Read the subgraph list last: an empty list in
a graph over a few hundred lines is usually a missed boundary.

## Common pitfalls

| Pitfall | Symptom | Fix |
|---|---|---|
| Designing nodes before channels | Two nodes write the same channel and the run raises `InvalidUpdateError` | Declare the channel with a reducer, or give one writer the ownership |
| A node that hides a sub-flow | The node is untestable alone, and its retry repeats several effects | Split it, or promote the sub-flow to a subgraph |
| A router that writes | The decision and the update disagree after a replay | Move the write into a node and keep the router pure |
| A loop without a state-driven exit | The run ends only when the recursion limit is reached | Make the exit condition part of the state |
| A saver added late | Every earlier test now needs a `thread_id` | Decide at `compile()`, and pass `None` where the saver is not wanted |
| A subgraph for two nodes | Namespace bookkeeping with no reuse | Keep it in the parent until a second consumer appears |

## Next steps

- [Workflows and agents](workflows-and-agents.md) — Six orchestration shapes, each a complete program
- [Overview](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
