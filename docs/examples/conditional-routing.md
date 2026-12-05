# Conditional routing

<p class="subtitle">A router that sends the run round a loop.</p>

A conditional edge is a function from the current state to a destination. The destination can be one
node, several nodes, a list of `Send` tasks, or nothing at all, and the decision is made at run time
rather than at build time. It is the only mechanism that turns a fixed pipeline into a loop or a
branch, which makes it the one edge type worth learning first.

## The problem

A support program has two kinds of question and two answering nodes, and it must choose between them
from the question alone. The same program also ends its run from inside a node instead of from an
edge, which is the second form of the same decision: who chooses the next node, the edge or the node.

<figure class="dg">
--8<-- "snippets/diagrams/ex-router-loop.svg"
<figcaption><strong>Figure 1.</strong> <code>classify</code> writes a route, the router reads it and picks <code>fast</code> or <code>slow</code>, both lead to <code>polish</code>, and <code>polish</code> ends the run itself with <code>goto(END)</code>.</figcaption>
</figure>

The router runs after the writes of the step it follows have merged, so it reads the state the
previous node produced — `classify` writes `route`, the router reads it. A router is not a node: it is
never scheduled, it cannot write to a channel, and it does not appear in a stream of updates. Its only
output is where the next task starts.

## The program

```python
import langgraph_rs as lg

graph = lg.StateGraph({"question": "last_value", "answer": "last_value", "route": "last_value"})
graph.add_node("classify", lambda state: {"route": "fast" if len(state["question"]) < 20 else "slow"})
graph.add_node("fast", lambda state: {"answer": "quick answer"})
graph.add_node("slow", lambda state: {"answer": "researched answer"})
graph.add_node(
    "polish",
    lambda state: lg.Command(update={"answer": state["answer"].upper()}, goto=lg.END),
)
graph.add_edge(lg.START, "classify")
graph.add_conditional_edges("classify", lambda state: state["route"], {"fast": "fast", "slow": "slow"})
graph.add_edge("fast", "polish")
graph.add_edge("slow", "polish")

print(graph.compile().invoke({"question": "What is a superstep?", "answer": "", "route": ""}))
```

```text
{'answer': 'RESEARCHED ANSWER', 'question': 'What is a superstep?', 'route': 'slow'}
```

The question is 21 characters, so `classify` writes `slow`, the router returns `slow`, and `slow`
answers. The `path_map` argument `{"fast": "fast", "slow": "slow"}` maps symbolic router keys to node
names: when the map is present, a key missing from it is an error rather than a node lookup. `polish`
then returns `Command(update=..., goto=lg.END)`, which applies the update and routes to `END` in one
object — the in-node form of the same decision.

## Loops through the same edge

A loop is a conditional edge that points back at the node it came from. The recursion limit is what
ends a loop that never satisfies its own condition.

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("spin", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "spin")
graph.add_conditional_edges("spin", lambda state: "spin")     # never leaves

try:
    graph.compile().invoke({"n": 0}, {"recursion_limit": 5})
except GraphRecursionError:
    print("stopped by the recursion limit")
```

```text
stopped by the recursion limit
```

Changing the router to `"spin" if state["n"] < 3 else lg.END` makes the same graph finish with
`{'n': 3}`, because `END` is a destination the router may return directly. The default budget is
10007 super-steps; the second argument of `invoke` and `compile(recursion_limit=...)` both override
it for the run and for the graph respectively.

## The same graph in Rust

The native router returns a `Route`, and the node-side equivalent of `Command(goto=...)` is
`NodeOutput::goto(END)`, which postdates any update written in the same object.

```rust
// examples/routing/native_demo.rs — the same routing decisions against the native API.
use langgraph_rs::{
    END, NodeOutput, Route, RunConfig, START, State, StateGraph, StateSchema, reducers,
};

impl State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("question")
            .last_value("answer")
            .last_value("route")
            .with_reducer("trace", reducers::append())
    }
}

fn build() -> langgraph_rs::CompiledGraph<DemoState> {
    StateGraph::<DemoState>::new()
        .add_node("classify", |state: &DemoState| {
            let route = if state.question.len() < 20 {
                "fast"
            } else {
                "slow"
            };
            Ok(NodeOutput::new()
                .set("route", route)
                .set("trace", json!(["classify"])))
        })
        .add_node("polish", |state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", state.answer.to_uppercase())
                .set("trace", json!(["polish"]))
                .goto(END))
        })
        .add_edge(START, "classify")
        .add_conditional_edges("classify", |state: &DemoState| {
            Ok(Route::node(state.route.clone()))
        })
        .add_edge("fast", "polish")
        .add_edge("slow", "polish")
        .set_finish_point("polish")
        .compile()
        .expect("graph compiles")
}
```

`Route::node` and `Route::end` are the two common constructors; `Route::nodes` routes to several
nodes in one step, and `Route::sends` fans out. The Python binding returns a node name or a list of
`Send` objects for the same cases.

## Why it works

| Router return value | What happens |
|---|---|
| A node name (`"fast"`) | That node is scheduled for the next super-step |
| `END` (or an empty list) | Nothing is scheduled and the run finishes |
| A list of node names | Every named node is scheduled in the next super-step |
| A list of `Send` objects | One task per `Send`, each with its own input |
| `None` | `ValueError: Branch did not return a valid destination` |

1. `classify` runs in the first super-step and writes `route`.
2. The write merges, then the router of `classify` is called with the merged state and returns `slow`.
3. `slow` is scheduled in the next super-step; `fast` is not.
4. `polish` returns a `Command` carrying both an update and a `goto`, so the update is merged and the
   run is routed to `END` at the same time.

Two failures are worth telling apart. A name that exists but is missing from the `path_map` raises
`RuntimeError: invalid route from 'c': router returned 'x' which is not present in the path map`. A
name that is not a node at all, with no path map in play, does not raise: the engine drops the route
with a warning on stderr (`node 'c' routed to unknown node 'nope'; ignoring it`) and the run ends,
which is easy to mistake for a graph that finished normally.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| Router returns `None` | `ValueError: Branch did not return a valid destination` | Return a node name, `END`, or an empty list |
| Router returns a misspelled node name | The route is dropped with a warning and the run ends quietly | Check the names, or pass a `path_map` so the mistake raises |
| Router key absent from the `path_map` | `RuntimeError: invalid route from …` naming the key | Add the key or drop the map |
| A loop with no reachable exit | `GraphRecursionError` after 10007 super-steps | Make the condition reachable, or set a smaller limit |
| Routing on a channel the same node writes | Works: the router sees the merged write | Nothing — but keep the write and the read obvious |
| A router with side effects | Routers run on every visit and produce only a destination | Keep routers pure |

## Next steps

- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
- [Memory and stores](memory-store.md) — Facts that outlive the thread
