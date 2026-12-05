# Parallelism

<p class="subtitle">Supersteps, fan-out, joins and the ordering guarantees behind them.</p>

A Pregel super-step is the unit of concurrency. Every task that is ready at the start of the step runs
before the step ends; writes are merged once, in task order, and only then does routing choose the next
step. That single rule explains both the parallelism and the determinism of the engine.

Parallelism is therefore declared, not improvised: two edges out of one node are two tasks in the same
step, and a join is a barrier that waits for the sources it names.

## Super-steps are the unit of concurrency

Every node ready at the start of a step runs in that step, and nothing merges until all of them finish.

<figure class="dg">
--8<-- "snippets/diagrams/parallel-superstep.svg"
<figcaption><strong>Figure 1.</strong> Three tasks are scheduled into one super-step, run concurrently, and their writes merge once in task order.</figcaption>
</figure>

The dispatch node emits three `Send` values, so the step contains three worker tasks. Their completion
order is not fixed — whichever finishes first is not part of the contract — but the merge walks the task
list, so the resulting state is identical on every run. That is the deal the engine offers: concurrent
execution with a deterministic fold.

## Fan-out with edges

Two static edges out of `START` put both nodes in the first super-step.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b']}
```

Both nodes see the same input state, and neither sees the other's write. The result is ordered because
`append` folds in task order, not because `a` finished before `b`.

The same shape works from any node: several outgoing edges mean several tasks in the next step. A
conditional edge that returns several targets does the same at runtime.

## Joins

`add_edge(["a", "b"], "merge")` is not two independent edges. The builder creates a
`join:a+b:merge` barrier; each source writes its name, and `merge` is scheduled only once both names
are present.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_node("x", lambda state: {"out": ["x"]})
graph.add_node("merge", lambda state: {"out": ["merge"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("b", "x")
graph.add_edge(["a", "x"], "merge")
graph.add_edge("merge", lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b', 'x', 'merge']}
```

The sources arrive in different super-steps — `a` in the first, `x` in the second — and `merge` still
runs once, in a third. The barrier remembers which names have written, so a join never double-counts and
never runs early.

Two ordinary edges (`a → merge` and `x → merge`) are a different wiring: each one fires as soon as its
own source finishes, so with staggered sources the target runs once per edge. With sources that land in
the same step the engine still de-duplicates the task, which makes the difference easy to miss. Use the
list form when the target needs every source.

## Fan-out with Send

`Send` creates one task per item and bypasses node-name de-duplication, so the same node can run several
times in one super-step with different inputs.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "dispatch")

print(graph.compile().invoke({"items": []}))   # {'items': [0, 1, 2]}
```

Each worker receives the `Send` argument as its input state, so the map step does not have to encode
work items into a channel first. The number of workers is decided at run time, which is the case static
edges cannot express.

A `Send` argument that is an object becomes the task's state override; a non-object argument becomes a
scalar input. With `None` the node runs with the current state, which is the fan-out form for
"same state, several branches".

## Merging writes

Results are folded in task order before any routing happens. A channel decides what multiple writes
mean, and that decision is the difference between a fan-in and a failure.

<figure class="dg">
--8<-- "snippets/diagrams/parallel-conflict.svg"
<figcaption><strong>Figure 2.</strong> Two writes to one <code>last_value</code> channel in one step is an ambiguity the engine reports; a reducer turns the same writes into a fold.</figcaption>
</figure>

| Channel | Concurrent writes |
|---|---|
| `last_value` | Rejected with `InvalidUpdateError`; identical values are rejected too |
| `any_value` | Last write wins |
| `append` / a reducer | Folded left to right in task order |
| `topic` | Every write appended |

Fan-out therefore normally writes through a reducer. Two nodes writing the same `last_value` channel is
an ambiguity, not a merge policy, and the engine reports it instead of silently choosing a winner.

## What merge conflict looks like

The conflict is raised at merge time, after the nodes have run, and no write from that step is
committed.

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": 1})
graph.add_node("b", lambda state: {"v": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], lg.END)

try:
    graph.compile().invoke({"v": 0})
except InvalidUpdateError as error:
    print(error)
# At key 'v': Can receive only one value per step. Use an Annotated key to handle multiple values.
```

The Rust engine raises the same condition as `Error::ConcurrentUpdate` with the channel, the competing
nodes and a suggestion to declare a reducer. In both cases the fix is a channel-level decision, not a
retry.

## Ordering and determinism

`stream_mode="tasks"` reports a start and a finish record for every task. The trigger names the channel
that scheduled it:

| Trigger | Meaning |
|---|---|
| `branch:to:<node>` | One static or conditional edge |
| `join:<sources>:<node>` | A multi-source join barrier opened |
| `__pregel_push` | A `Send` task |

Start events are emitted as soon as a task begins; completion events arrive in task order at the end of
the super-step. With several workers the start order can vary between runs while the merged state stays
the same, which is exactly the guarantee a deterministic pipeline needs.

The concurrency limit is a separate knob: the Rust pool sizes itself from the machine (clamped between
two and sixteen threads), and `max_concurrency` caps the workers of one super-step as well as the
breadth of `batch`. It changes timing, never the merged result.

## From Rust

`Send` is built with `Send::with_arg`, and the worker reads its argument from the state. The example
below also embeds a child graph, so it shows the fan-out and the boundary in one build.

```rust
// excerpt: examples/subgraph/native_demo.rs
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
```

The `results` channel is declared with a reducer in the schema
(`StateSchema::dynamic().with_reducer("results", reducers::append())`), which is what lets several
worker tasks write it in one super-step. Without that declaration the same graph fails with a
concurrent-update error.

## Choosing a fan-out shape

| Need | Shape | Choose when |
|---|---|---|
| A fixed set of branches | Two or more edges | The branches are known when the graph is built |
| One node runs after all branches | `add_edge([sources], target)` | Every branch must contribute before the next step |
| One task per item in a list | `Send` | The number of branches is data-dependent |
| The same node with different inputs | `Send` | De-duplication by node name would collapse the tasks |
| Branch order must be deterministic | A reducer channel | The branches write the same channel |
| No shared writes at all | Independent edges to `END` | The branches are side effects, not state updates |

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `InvalidUpdateError` after adding a branch | Two tasks wrote one `last_value` channel | Declare a reducer on the channel |
| The join runs twice | Two separate edges were used, and the sources landed in different steps | `add_edge([sources], target)` |
| A `Send` worker sees the parent state, not its argument | The argument was `None` | Pass `Send::with_arg(node, value)` |
| The merged order looks arbitrary | One of several writes won because the channel has no reducer | Write through `append` or a commutative reducer |
| Only one `Send` task ran | The router returned one `Send`, not a list | Return a list of `Send` values |
| A parallel branch is silently skipped | Its trigger never fired | Check the edge and the router's return value |
| The fan-out is slower than expected | `max_concurrency` caps the workers | Raise it, or check the pool size |

## Next steps

- [Fault tolerance](fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
