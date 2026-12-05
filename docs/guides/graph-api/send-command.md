# Use Send and Command

<p class="subtitle">Route with a state update (`Command`) or fan out with `Send`.</p>

A conditional edge chooses where a run goes next. Two objects extend that decision: `Command` lets a node
write state and choose the next node in one return value, and `Send` starts one task per item with its own
input. This page covers both, the state of a paused thread they can resume, and how they differ from a
plain router.

## Two ways to move the run

`Command` is a return value that carries a route and an update together; `Send` is a task descriptor that
carries one input for one node.

<figure class="dg">
--8<-- "snippets/diagrams/send-fanout-join.svg"
<figcaption><strong>Figure 1.</strong> A dispatcher emits one <code>Send</code> per item, each worker task receives only its own input, and a reducer channel joins their writes back into the shared state.</figcaption>
</figure>

The diagram shows the shape that `Send` exists for. The dispatcher does not know how many workers to start
until it reads the state, so the fan-out cannot be drawn as edges. Each `Send` names the node and the
input, the engine schedules every one of them in the same super-step, and each worker sees only its own
input rather than the whole state. The worker writes land in one channel, which is why that channel needs
a reducer: several tasks write it in the same super-step.

## `Command`: write and jump in one return value

A `Command` is what a node returns when the decision belongs to the node: it applies the update, then
routes.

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

The update is applied before the jump, so `b` reads the value `a` wrote in the same return value. `goto`
accepts a node name, a list of node names (a fan-out in the next super-step), or `END`; the list form is a
convenient way to schedule two branches without declaring edges.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("start", lambda state: lg.Command(update={"seen": ["start"]}, goto=["x", "y"]))
graph.add_node("x", lambda state: {"seen": ["x"]})
graph.add_node("y", lambda state: {"seen": ["y"]})
graph.add_edge(lg.START, "start")
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(sorted(graph.compile().invoke({"seen": []})["seen"]))   # ['start', 'x', 'y']
```

A `Command` without `goto` carries only the update, and the static edges of the node still decide what
runs next. A `Command` with `goto=END` ends the branch from inside the node, which is how a node finishes
a run without a router.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: lg.Command(update={"v": 1}))
graph.add_node("b", lambda state: {"v": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"v": 0}))          # {'v': 1}
```

The second node never runs: the update landed, and the static edge from `a` was followed because the
`Command` named no target.

!!! warning "`Command` belongs to a node, not to a router"
    A router has no channel to carry an update, so a `Command` returned from `add_conditional_edges` is
    ignored: the engine warns on stderr that a router returned a `Command` and the run ends that branch.
    Return the `Command` from the node instead.

## `Send`: one task per item

`Send` is the dynamic fan-out primitive: it names a node and the input that task should receive, and the
engine starts one task per `Send`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "src",
    lambda state: [lg.Send("worker", {"i": i}) for i in range(3)],
)
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

Two things make that work. The channel has a reducer, because three tasks write it in the same super-step;
a `last_value` channel would reject the second write. And the router returns the `Send` objects instead of
a node name, so the graph learns the fan-out width at run time.

An object payload becomes the worker's whole state; any other JSON value is passed to the worker as a raw
scalar input.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("worker", lambda state: {"items": [state]})
graph.add_conditional_edges(lg.START, lambda state: [lg.Send("worker", 5)])
graph.add_edge("worker", lg.END)

print(graph.compile().invoke({"items": []}))      # {'items': [5]}
```

The worker receives `5`, not the state mapping. That is the difference between the two payload forms: an
object replaces the state for that task, a scalar is handed over as the input value and read directly.

Rust exposes both, plus the ability to send the current state unchanged and a per-task timeout override:

| Rust call | Meaning |
|---|---|
| `Send::to(node)` | Run `node` with the current state |
| `Send::with_arg(node, json!({...}))` | Run `node` with this object as its state |
| `Send::with_timeout(duration)` | Override the node's timeout for this task |
| `Route::send(send)` / `Route::sends([..])` | Fan out from a router |
| `NodeOutput::send(send)` | Fan out from a node's return value |
| `Command::send(send)` | Carry sends on a `Command` |

Sending the same node many times in one super-step is a fan-out, not a loop: a hundred `Send` values are a
hundred tasks of that step, though the worker pool bounds how many run at once, and their writes merge in
task order rather than in completion order.

## `Send` or a conditional edge

The two mechanisms answer different questions, and mixing them up is the most common source of fan-out
code that runs one item instead of many.

| Need | Mechanism | Why |
|---|---|---|
| One successor, chosen from the state | Conditional edge | The router returns a name; the edge declares the options |
| One successor, plus a write from the same decision | `Command(goto=...)` from the node | A router cannot carry an update |
| N successors, N decided at run time | `Send` per item | Edges are static and cannot express a dynamic width |
| N successors, each with a different input | `Send` with a distinct argument | Each task gets its own state, not the shared one |
| A fan-out that also updates the shared state | `Send` plus a reducer channel | The worker writes are one channel's batch |
| A jump back into the same node with new state | `Command(goto=...)` or a conditional edge | A single `Send` is a task, not a loop |

## `Command` or `Send` (decision table)

`Command` and `Send` are both "override the routing", so the choice is about what varies: the next node,
or the number of tasks.

| Situation | Use |
|---|---|
| The node knows where to go next, and the jump depends on what it wrote | `Command(goto=...)` |
| The branch should end from inside the node | `Command(goto=END)` |
| The number of next tasks is decided at run time (map over a list) | One `Send` per item |
| Each next task needs its own input | `Send` with an argument |
| The next node is fixed | A plain edge |
| The next node depends on the state and nothing is written | A router |

## Resuming a paused thread with `Command(resume=...)`

A run paused by `interrupt()` is continued by handing the answer back to the paused call. `Command(resume=...)`
is the object form of that answer, and it requires a checkpointer so the paused thread exists.

```python
import langgraph_rs as lg
from langgraph_rs.types import Command, interrupt


def ask(state):
    answer = interrupt({"question": "approve?"})
    return {"answer": answer}


graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", ask)
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "review-1"}}

paused = app.invoke({"answer": ""}, config)          # returns with __interrupt__
print(paused["__interrupt__"])                        # the payload ask() raised

print(app.invoke(Command(resume="yes"), config))      # {'answer': 'yes'}
```

Three rules make the resume work. The thread id identifies the paused run, the paused node re-runs from
the start and the `interrupt()` call returns the resume value instead of raising, and the value is
validated against the schema the interrupt declared when it was raised. A resume value that does not match
that schema fails the node rather than being coerced.

`Command::resume(value)` is the Rust constructor for the same object, and `CompiledGraph::resume_command`
applies it to a thread. `Command::continue_thread()` is the variant for a thread paused by a static
`interrupt_before` / `interrupt_after` hook, which has no value to hand back.

## The same two objects in Rust

Rust builds both objects directly: `Send::with_arg` for a task with its own input, and `Command` for the
resume and update forms. The compiled fan-out example is the smallest complete program:

```rust
// examples/subgraph/native_demo.rs — one Send per number, then a reducer channel.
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
```

`child()` is the one-node subgraph declared earlier in the same example, and `NUMBERS` is its four-element
input list; the excerpt keeps the fan-out and the edges that follow it.

The `results` channel is declared with `reducers::append()`, which is what lets the worker tasks write it
in one super-step. `dispatch` returns a `NodeOutput` that carries four `Send` values and no writes at all;
the sends alone are what schedule the next step.

A Rust `Command` carries the same fields as the Python one, plus the parent-graph jump:

| Field | Meaning |
|---|---|
| `resume` | The value handed to a paused `interrupt()` |
| `update` | Channel writes applied before the jump |
| `goto` | Target nodes; empty means "follow the static edges" |
| `sends` | Dynamic tasks carried by the command |
| `parent` | Jump to a node of the parent graph, from inside a subgraph |

`Command::resume(value)`, `Command::continue_thread()`, `Command::goto(node)`, `Command::goto_parent(node)`,
`Command::send(send)` and `Command::with_update([...])` are the constructors; `From<Command> for NodeOutput`
means a node may return either type.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Fan-out writes into a `last_value` channel | A concurrent-update error on the second worker | Give the channel a reducer |
| A `Send` argument that is not an object | The worker receives a scalar, not the state | Wrap the input in an object, or read the scalar deliberately |
| Expecting `Send` completion order | Writes merge in task order, not in finish order | Sort or tag the results if order matters |
| Returning a `Command` from a router | Ignored, with a warning on stderr | Return it from the node |
| Resuming without a checkpointer | No paused thread exists to resume | Compile with a saver and pass the same thread id |
| Treating one `Send` as a loop | One task runs once | Loop with a router, or emit one `Send` per iteration |

## Next steps

- [Configure nodes](nodes.md) — Runtime context, retries, timeouts, error handlers and caching
- [Visualize your graph](visualize.md) — Render the graph as Mermaid, PNG or DOT
- [Overview](../persistence/index.md) — Checkpoints for a thread, stores for data that outlives it
