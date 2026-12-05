# Parallelism and Send

<p class="subtitle">Two nodes in one super-step, then one task per item.</p>

A graph fans out in two ways. Several edges leaving one node put all their targets in the same
super-step, which is static fan-out. `Send` builds the fan-out at run time: a router returns one
`Send` per item, and the engine runs them as separate tasks of the same step. The second form is what
makes map/reduce work when the number of items is only known while the graph is running.

## The problem

The program squares a list of numbers with one worker task per number, sums the squares in a reducer
node, and then runs a compiled child graph that scales the total. The width of the fan-out comes from
the data, not from the shape of the graph.

<figure class="dg">
--8<-- "snippets/diagrams/ex-send-fanout.svg"
<figcaption><strong>Figure 1.</strong> <code>dispatch</code> emits one <code>Send</code> per number, four worker tasks run in one super-step, <code>append</code> merges their writes, <code>reduce</code> totals the list and the child graph scales the total.</figcaption>
</figure>

The four workers do not see each other and do not see the parent state: each receives the payload of
its own `Send` as the state of its task. Their writes land in `results` and merge through `append`.
`reduce` runs once in the following super-step, with all four writes already merged, because the edge
from `worker` is evaluated per node per super-step rather than per task.

## The program

```python
import langgraph_rs as lg

NUMBERS = [3, 8, 1, 6]

graph = lg.StateGraph({"results": "append", "total": "last_value"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"results": [state["number"] ** 2]})
graph.add_node("reduce", lambda state: {"total": sum(state["results"])})
graph.add_edge(lg.START, "dispatch")
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"number": number}) for number in NUMBERS]
)
graph.add_edge("worker", "reduce")
graph.add_edge("reduce", lg.END)

state = graph.compile().invoke({"results": []})
print(sorted(state["results"]), state["total"])
```

```text
[1, 9, 36, 64] 110
```

`dispatch` returns no writes; its router returns the four `Send` objects. Each `Send` names a node and
carries the input for one task, so `worker` reads `state["number"]` from its own payload and writes a
single square. The list is printed in sorted order because the landing order of parallel writes is an
implementation detail — the merged content is the contract, not the sequence.

## Adding a child graph

A compiled graph can be added as a node. The child runs in its own namespace, and its writes return to
the parent through the mapping that `add_node` installs.

```python
import langgraph_rs as lg

child_graph = lg.StateGraph({"total": "last_value", "factor": "last_value", "scaled": "last_value"})
child_graph.add_node("scale", lambda state: {"scaled": state["total"] * state["factor"]})
child_graph.add_edge(lg.START, "scale")
child_graph.add_edge("scale", lg.END)
child = child_graph.compile()

graph = lg.StateGraph({"total": "last_value", "factor": "last_value", "scaled": "last_value"})
graph.add_node("reduce", lambda state: {"total": 110})
graph.add_node("scaled", child)
graph.add_edge(lg.START, "reduce")
graph.add_edge("reduce", "scaled")
graph.add_edge("scaled", lg.END)

print(graph.compile().invoke({"total": 0, "factor": 2, "scaled": 0}))
```

```text
{'factor': 2, 'scaled': 220, 'total': 110}
```

The child inherits the parent's checkpointer when one is configured, so a child does not need its own
`compile(checkpointer=...)` to be resumable. Its state type is the parent's in this example; a child
with a different state shape needs the mapped form, which converts the parent state into the child
state and the child result back into parent writes.

## The same graph in Rust

`Send::with_arg` builds the payload, `NodeOutput::send` attaches it to the node's output, and
`add_subgraph` embeds the compiled child.

```rust
// examples/subgraph/native_demo.rs — the same fan-out and child graph against the native API.
use langgraph_rs::{JsonState, NodeOutput, RunConfig, Send, StateGraph, StateSchema, reducers};

fn schema() -> StateSchema {
    StateSchema::dynamic().with_reducer("results", reducers::append())
}

fn build() -> langgraph_rs::CompiledGraph<JsonState> {
    StateGraph::<JsonState>::with_schema(schema())
        .add_node("dispatch", |_state: &JsonState| {
            let mut output = NodeOutput::new();
            for number in NUMBERS {
                output = output.send(Send::with_arg("worker", json!({ "number": number })));
            }
            Ok(output)
        })
        .add_node("worker", |state: &JsonState| {
            let number: i64 = state.get_as("number").unwrap_or_default();
            Ok(NodeOutput::new().set("results", json!([number * number])))
        })
        .add_node("reduce", |state: &JsonState| {
            let mut results: Vec<i64> = state.get_as("results").unwrap_or_default();
            results.sort_unstable();
            let total: i64 = results.iter().sum();
            Ok(NodeOutput::new()
                .set("sorted_results", json!(results))
                .set("total", json!(total)))
        })
        .add_subgraph("scaled", child())
        .set_entry_point("dispatch")
        .add_edge("worker", "reduce")
        .add_edge("reduce", "scaled")
        .set_finish_point("scaled")
        .compile()
        .expect("graph compiles")
}
```

The child is built by `child()` in the same file and returns
`Arc<CompiledGraph<JsonState>>`, which is the type `add_subgraph` expects. Fan-out from a router uses
`Route::sends([...])` instead of a node's `NodeOutput::send`, and both forms produce one task per
`Send` in the same super-step.

## Why it works

1. `invoke` seeds `results` with `[]` and `total` with nothing, since `append` and `last_value` supply
   their defaults.
2. `dispatch` runs in the first super-step and returns an empty mapping; its router returns four
   `Send` objects, each carrying its own payload.
3. Four `worker` tasks run in the second super-step. Each one sees only its payload, and each write
   goes through `append`.
4. The edge from `worker` schedules `reduce` once in the third super-step, where `results` holds all
   four squares; `reduce` writes `total`.
5. The child node runs `scale` in its own namespace, and its write returns to the parent as `scaled`.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A shared channel with no reducer | `InvalidUpdateError` from the concurrent writes | Declare `append` or another reducer |
| Depending on the order of the results | The landing order of parallel writes is not defined | Sort before comparing or printing |
| A `dispatch` node that writes the workers' channel | The dispatch write collides with the worker writes | Return an empty mapping from the dispatcher |
| No edge from the worker to the reducer | The reducer never runs and the total is missing | Connect the worker to the join node |
| Compiling the child with its own checkpointer | Unnecessary; the parent passes its saver down | Compile the child with `compile()` only |

## Next steps

- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
- [Memory and stores](memory-store.md) — Facts that outlive the thread
- [Pause for human input](interrupts.md) — Pause a run, then resume it with an answer
