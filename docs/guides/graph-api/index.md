# Graph API

<p class="subtitle">Model a workflow as state, nodes and edges, then run it.</p>

The Graph API is the explicit way to build an agent or workflow: a **state** is declared with
typed channels, **nodes** are functions that read the state and return updates, **edges** connect
them, and `compile()` turns the result into a graph that can be invoked, streamed, checkpointed and
paused. The API is the code form of the flow chart sketched on a whiteboard.

Everything else in this documentation builds on the four objects on this page: state, nodes, edges and
the compiled graph.

## The mental model

A run has three moving parts and one boundary.

<div class="dg-grid" markdown>

-   **State** is the shared memory of a run. It is a set of named *channels*; every channel decides
    how a write lands in it (replace, append, sum, merge by id, …).
-   **Nodes** are plain functions. A node receives a read-only view of the state and returns a
    mapping of the channels it wants to change. It never mutates the state in place.
-   **Edges** decide what runs next — statically (`a → b`) or through a router function that reads the
    state.
-   The **super-step** is the unit of progress: every task scheduled in a step runs, all writes merge,
    and *then* the edges choose the next step.

</div>

Two consequences follow, and they explain most of the behaviour later pages describe:

1. **A node never sees a half-written step.** Writes of one super-step become visible together, which
   is why parallel branches cannot interfere with each other's updates.
2. **Every observable feature rides the same boundary.** Checkpoints, stream updates, interrupts and
   cooperative stops all happen *between* super-steps, never inside one.

## The four declarations

A graph is four declarations and one call. The diagram lists them in the order they are
introduced; the same shapes appear in every later guide.

<figure class="dg">
--8<-- "snippets/diagrams/graph-build-pipeline.svg"
<figcaption><strong>Figure 1.</strong> The four declarations — state, nodes, edges and node configuration — are validated by <code>compile()</code> into a graph that can be invoked, streamed, resumed or inspected.</figcaption>
</figure>

| Declaration | What you write | Where it goes |
|---|---|---|
| State | A schema of channels with merge rules | `StateGraph({...})` or a `TypedDict` |
| Nodes | Functions `state → writes` | `add_node(name, fn)` |
| Edges | Static links and router functions | `add_edge`, `add_conditional_edges` |
| Node configuration | Retries, timeouts, error handlers, cache policy | keyword arguments on `add_node` |

`compile()` validates the wiring — an entry point exists, every router destination is known — and
freezes the graph so it can no longer be edited. The result is a runnable object, and that object is
what every other page talks about.

## A complete graph in fifteen lines

The smallest useful program: one channel, one node, two edges.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))            # {'value': 1}
```

Three things to notice:

- `"last_value"` is a **channel policy**: when two writes reach the channel in one super-step, the
  newest one wins. Swap it for `"append"` and `{"value": …}` becomes a list.
- `START` and `END` are sentinels, not nodes. Edges from `START` are entry points; an edge to `END`
  finishes a branch.
- `invoke` returns the **final state**, not the node's return value. The node returned
  `{"value": 1}`; the state after merging is `{"value": 1}` too, but with more channels the two differ.

The same graph, compacted into the builder style used by the examples:

```python
import langgraph_rs as lg

app = (
    lg.StateGraph({"value": "last_value"})
    .add_node("inc", lambda state: {"value": state["value"] + 1})
    .add_edge(lg.START, "inc")
    .add_edge("inc", lg.END)
    .compile()
)
print(app.invoke({"value": 0}))            # {'value': 1}
```

## Super-steps are the unit of progress

One invocation seeds the channels from the input, then repeats a super-step until nothing is
scheduled. The loop below is the whole execution model; the rest of the runtime is bookkeeping around
it.

<figure class="dg">
--8<-- "snippets/diagrams/super-step-runtime.svg"
<figcaption><strong>Figure 2.</strong> Inside one super-step: every scheduled task runs, its writes merge through the channel reducers, the checkpoint is written, and only then do the edges decide the next step.</figcaption>
</figure>

Reading the diagram left to right:

| Stage | What happens | What you can observe |
|---|---|---|
| Schedule | Tasks queued for the step are taken | `stream_mode="tasks"` names them |
| Run | Each task calls its node with the state; the node returns writes | `stream_mode="updates"` after the step |
| Merge | Writes go through each channel's reducer | `stream_mode="values"` shows the merged state |
| Checkpoint | With a saver, the step is persisted | `get_state(config)` |
| Route | Edges of the nodes that ran pick the next tasks | `snapshot.next` |

The number of super-steps is what the **recursion limit** counts (10007 by default). A loop of ten
nodes that cycles five times costs five steps per lap, not fifty.

## Entry points, branches and joins

- **One edge from `START`** — a linear graph: the node runs on the first super-step.
- **Several edges from `START`** — those nodes run in parallel on the first super-step, and their
  writes merge once.
- **A conditional edge from `START`** — the entry point is chosen at runtime; `add_conditional_edges(START, router)`
  is how a graph starts in a different place depending on the input.
- **Several edges into one node** — a join. The target runs **once**, after every parent has written,
  so it sees the merged state of all of them.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": lambda left, right: left + right})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("join", lambda state: {"seen": ["join"]})
graph.add_edge(lg.START, "a")          # both run on super-step 1
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")            # join runs on super-step 2
graph.add_edge("b", "join")            # …once, with both writes visible
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"seen": []}))    # {'seen': ['a', 'b', 'join']}
```

## Loops and the recursion limit

A loop is an edge that points backwards, usually behind a router.

<figure class="dg">
--8<-- "snippets/diagrams/control-flow-loop.svg"
<figcaption><strong>Figure 3.</strong> A router decides between ending the run and taking the same edge again. The step budget is the loop guard: when it is spent the run raises <code>GraphRecursionError</code> instead of hanging.</figcaption>
</figure>

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")   # always loops

try:
    graph.compile().invoke({"n": 0})
except GraphRecursionError:
    print("recursion limit hit")     # 10007 super-steps by default
```

Pass `{"recursion_limit": 25}` to `invoke` for a per-run budget, or `compile(recursion_limit=25)` to
set the default for every run of that graph.

## What `compile()` checks

Compiling is where wiring mistakes surface — before any state is written, and before a user ever sees
a half-finished run.

| Mistake | What you get |
|---|---|
| No edge leaves `START` | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| Router returns a key missing from the `path_map` | `RuntimeError: invalid route from …: router returned … which is not present in the path map` |
| Router returns `None` | `ValueError: Branch did not return a valid destination` |
| Two writes to one channel in a step, and no reducer | `InvalidUpdateError` at run time |
| Editing the graph after `compile()` | The graph is frozen; add the node before compiling |

!!! tip "Compile once, run many times"
    `compile()` is deliberately cheap-ish and deliberately final: it is the point where a graph stops
    being a builder and starts being a runnable. Build graphs at import time, compile them once, and
    keep the result — that is what the production guides do.

## Using the Graph API from Rust

The Rust crate is where the runtime lives, and the bindings mirror it one-for-one. A state is
a plain struct; its schema is a trait implementation; nodes are closures that return
`Result<NodeOutput>`; `compile()` returns a `CompiledGraph`.

```rust
use langgraph_rs::{NodeOutput, RunConfig, State, StateGraph, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let graph = StateGraph::<Counter>::new()
        .add_node("inc", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("inc")
        .compile()
        .unwrap();

    let output = graph.invoke(&Counter::default(), &RunConfig::new()).unwrap();
    assert_eq!(output.value, 1);
}
```

That snippet is the compiled example `examples/quickstart/docs_snippet.rs`, which the
[quickstart](../../getting-started/quickstart.md) includes verbatim, so it cannot drift from the code.

## Choosing the Graph API

| You want | Use |
|---|---|
| Explicit shared state that several steps read and update | Graph API |
| Visible branching, cycles and parallel super-steps | Graph API |
| Human-in-the-loop checkpoints at named points | Graph API |
| A straight-line pipeline of `@task` calls | [Functional API](../functional-api.md) |
| A quick script with no shared state | Neither — plain functions are enough |

The Graph API is the default for agents because an agent is a loop with state; the Functional API is
the escape hatch for the parts that are not.

## Related pages

| Piece | Page |
|---|---|
| State: channels, reducers, messages, input/output schemas | [Define and update state](state.md) |
| Edges: sequences, branches, loops and the recursion limit | [Build sequences, branches, and loops](control-flow.md) |
| `Command` and `Send`: routing with an update or a per-task input | [Use `Send` and `Command`](send-command.md) |
| Nodes: runtime context, retries, timeouts, handlers, caching | [Configure nodes](nodes.md) |
| Pictures of the compiled graph | [Visualize your graph](visualize.md) |
| The decisions behind a working graph, as a list | [Build checklist for the Graph API](checklist.md) |

## The same concepts in LangGraph

| This library | LangGraph 1.2.25 |
|---|---|
| `StateGraph({...})` / `StateGraph(TypedDict)` | `StateGraph(State)` |
| `"last_value"`, `"append"`, `"add"`, `"messages"` | `LastValue`, `BinaryOperatorAggregate`, `add_messages` |
| `add_edge`, `add_conditional_edges` | Identical |
| `START`, `END` | Identical |
| `compile(checkpointer=…)` | Identical |
| 10007-step recursion limit | `DEFAULT_RECURSION_LIMIT` |

The [LangGraph comparison](../../comparison/index.md) runs the same programs against both libraries
and diffs their output.

## Next steps

- [Build checklist for the Graph API](checklist.md) — The decisions a working graph needs, as a checklist
- [Define and update state](state.md) — Declare channels, reducers, messages and schema layers
- [Build sequences, branches, and loops](control-flow.md) — Sequences, branches, loops and the recursion limit
