# Build sequences, branches, and loops

<p class="subtitle">Sequences, branches, loops and the recursion limit.</p>

Nodes return writes; edges decide what runs next. A static edge fixes the successor, a conditional edge
routes through a function of the state, and the recursion limit bounds how many super-steps a run may
take. This page covers the three edge shapes, fan-out and joins, loops, and the exact errors a wrong
route produces.

## Edges decide what runs next

An edge is a declaration of what to schedule after a node ran, and the graph evaluates edges only after
every write of the current super-step has merged.

<figure class="dg">
--8<-- "snippets/diagrams/flow-edge-shapes.svg"
<figcaption><strong>Figure 1.</strong> The three edge shapes: a static edge fixes one successor, a conditional edge chooses among successors at run time, and a fan-out schedules several tasks whose writes a join collects.</figcaption>
</figure>

The first lane is the sequence: `a` runs, then `b`, one super-step each. The second lane is the branch:
the router reads the merged state and names one destination, so exactly one of `b` and `c` runs. The
third lane is the fan-out: several tasks are scheduled together, they run in the same super-step, and a
join node receives the merged writes of all of them.

## Static edges

A static edge names its target, and `START` / `END` mark the two boundaries of the graph.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

`START` and `END` are sentinels, not nodes. Edges from `START` are entry points; several of them put
their targets in the first super-step, which is the static form of fan-out. An edge to `END` finishes
that branch, and a run ends when no task is left scheduled.

In Rust the same builder methods exist. `add_edge(from, to)` takes anything that converts into
`Targets`, so one name, an array of names or a `Targets` value all work; `set_entry_point(name)` is the
single entry edge and `set_finish_point(name)` the single exit edge.

## Conditional edges

A conditional edge is a pure function of the state that returns the next destination. It runs after the
node's writes have merged, so the router already sees the update it is deciding on.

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

The router returns one of three things: a node name, a list of node names (a fan-out in the next
super-step), or `END`. Returning `END` finishes the branch without a node of its own.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("fan", lambda state: {"seen": ["fan"]})
graph.add_node("x", lambda state: {"seen": ["x"]})
graph.add_node("y", lambda state: {"seen": ["y"]})
graph.add_conditional_edges(lg.START, lambda state: ["x", "y"])
graph.add_edge("fan", lg.END)
graph.add_edge(["x", "y"], "fan")
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(sorted(graph.compile().invoke({"seen": []})["seen"]))   # ['fan', 'x', 'y']
```

A router is called once per super-step in which its source node ran, and its result is not stored in the
state: the decision is recomputed on every visit, which is what makes a router a valid loop condition.

## Symbolic keys with a `path_map`

A router that returns node names couples the decision to the graph layout. The `path_map` form maps
symbolic keys to real destinations, so the router can speak in outcomes (`"ok"`, `"retry"`) and the
graph decides what those mean.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("check", lambda state: {"value": 1})
graph.add_node("publish", lambda state: {"value": 2})
graph.add_conditional_edges("check", lambda state: "ok", {"ok": "publish"})
graph.add_edge(lg.START, "check")
graph.add_edge("publish", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

A list of node names is accepted as a shorthand when the keys are the names themselves. The map is
stricter than a bare name: a key that the map does not contain is a runtime error naming the source and
the key, instead of a route to a node that may not exist. In Rust the input is a `PathMap` and the
building method is `add_conditional_edges_mapped`; `PathMap::from([(key, target); N])`,
`From<Vec<(&str, &str)>>` and `From<IndexMap<String, Vec<String>>>` are the accepted shapes, and one key
may map to several targets.

## Routing from `START`

An edge may leave `START`, which makes the entry point itself dependent on the input.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "append"})
graph.add_node("review", lambda state: {"kind": ["review"]})
graph.add_node("ship", lambda state: {"kind": ["ship"]})
graph.add_conditional_edges(
    lg.START,
    lambda state: "risky" if len(state["kind"]) == 0 else "safe",
    {"risky": "review", "safe": "ship"},
)
graph.add_edge("review", lg.END)
graph.add_edge("ship", lg.END)

app = graph.compile()
print(app.invoke({"kind": []}))               # {'kind': ['review']}
print(app.invoke({"kind": ["seeded"]}))       # {'kind': ['seeded', 'ship']}
```

`set_conditional_entry_point(router)` is the same thing without a `path_map`. A graph cannot carry both
a static entry point and a conditional one; the compile step rejects the combination.

The remaining source of an entry point is `set_entry_point(name)`, which is one edge from `START`, and
`set_finish_point(name)`, which is one edge to `END`.

## Fan-out and join

Two edges from `START` put two nodes in the same super-step. Edges that meet again form a join, and the
join node sees the merged state of every parent.

<figure class="dg">
--8<-- "snippets/diagrams/flow-join-barrier.svg"
<figcaption><strong>Figure 2.</strong> Two branches of different lengths meet at one node: with separate edges the join fires once per super-step in which a parent finishes, and with a barrier it fires once, after both branches wrote.</figcaption>
</figure>

The picture separates two cases that look alike in code and behave differently at run time. Two plain
`add_edge` calls give the join node two independent triggers, so it runs once per super-step in which
either parent fires; with branches of unequal length that is two runs. The list form,
`add_edge([sources], target)`, installs a barrier channel named `join:<sources>:<target>` and the target
runs once, after every named source wrote.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b1", lambda state: {"seen": ["b1"]})
graph.add_node("b2", lambda state: {"seen": ["b2"]})
graph.add_node("j", lambda state: {"seen": ["j"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b1")
graph.add_edge("b1", "b2")
graph.add_edge(["a", "b2"], "j")
graph.add_edge("j", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b1', 'b2', 'j']}
```

The barrier is visible in the task stream: `j` reports the trigger `join:a+b2:j`, while an ordinary node
reports `branch:to:<name>`. The same graph with two separate edges runs `j` twice, once in the
super-step of `a` and once in the super-step of `b2`.

In Rust, `add_edges_from(["a", "b2"], "j")` installs the same barrier, and `Targets` carries the
multi-target form of a single edge.

## Loops

A loop is an edge that points backwards, usually behind a router. Nothing in the engine distinguishes a
loop from any other edge: the run keeps scheduling super-steps until no task is triggered, and the
router is the exit condition.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value", "rounds": "add"})
graph.add_node("write", lambda state: {"draft": state["draft"] + " x", "rounds": 1})
graph.add_node("review", lambda state: {})
graph.add_edge(lg.START, "write")
graph.add_edge("write", "review")
graph.add_conditional_edges(
    "review",
    lambda state: "write" if state["rounds"] < 3 else lg.END,
)

print(graph.compile().invoke({"draft": "", "rounds": 0}))
# {'draft': ' x x x', 'rounds': 3}
```

Each node in the loop body costs one super-step per visit, so the cost of a lap is the number of nodes
it visits, not the number of nodes in the graph. The `review` node returns an empty mapping on purpose: a
node that returned the state it received would write every channel again, and `rounds` would double on
every visit.

A router can also stop the graph from inside the loop by returning `END`, and a node can stop it with
`Command(goto=END)` (Python) or `NodeOutput::goto(END)` (Rust), which is the escape hatch when the
decision belongs to the node rather than to the edges.

## The recursion limit

The recursion limit is the number of super-steps a single run may execute, and it is the guard that
turns a runaway loop into an error instead of a hang.

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

try:
    graph.compile().invoke({"n": 0})
except GraphRecursionError as error:
    print(str(error).splitlines()[0])
```

The default budget is **10007** super-steps, the same number LangGraph uses, and a run that exceeds it
fails with `GraphRecursionError` whose first line reads
`Recursion limit of 10007 reached without hitting a stop condition.`

| Scope | Python | Rust | Precedence |
|---|---|---|---|
| Per run | `invoke(input, {"recursion_limit": 25})` | `RunConfig::new().with_recursion_limit(25)` | Wins over the graph default |
| Per graph | `compile(recursion_limit=25)` | `CompileOptions::new().with_recursion_limit(25)` | Used when the run sets none |
| Process default | — | `DEFAULT_RECURSION_LIMIT`, overridden by `LANGGRAPH_DEFAULT_RECURSION_LIMIT` | Falls back to 10007 |

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphRecursionError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("loop", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "loop")
graph.add_conditional_edges("loop", lambda state: "loop")

app = graph.compile(recursion_limit=50)
try:
    app.invoke({"n": 0}, {"recursion_limit": 5})     # the run wins over the graph
except GraphRecursionError as error:
    print(str(error).splitlines()[0])                # Recursion limit of 5 reached …
```

Two nodes are cheap to confuse. The limit counts super-steps, so a loop of ten nodes that cycles five
times costs fifty steps, not five. The Rust error variant carries the number too
(`Error::RecursionLimit(limit)`, displayed as `recursion limit of {limit} supersteps exceeded`), and
`CompiledGraph::recursion_limit()` reports the graph default.

!!! note "A budget is not a timeout"
    The recursion limit bounds progress, not wall-clock time. A loop whose nodes block for a minute
    each runs for hours before the budget expires; a per-node timeout is the tool for that, and it is
    described on [Configure nodes](nodes.md).

The Rust engine also exposes the remaining budget to nodes: `remaining_steps()` returns
`limit - step - 1` and `is_last_step()` reports whether the next super-step would exceed the budget, so
a node can bail out cleanly instead of failing the run. Both are injected as private channels and only
when the schema enables them.

## When a route is invalid

Wiring mistakes surface at two different moments: at `compile()`, when the graph is validated, and at
run time, when a router returns something the graph cannot use.

| Situation | When | Result |
|---|---|---|
| Router returns a key missing from `path_map` | Run time | `RuntimeError: invalid route from \`a\`: router returned \`nope\` which is not present in the path map` |
| Router returns a node that was never added | Run time | A warning on stderr, and the run ends with the writes it has |
| Router returns `None` | Run time | `ValueError: Branch did not return a valid destination` |
| `path_map` maps a key to `START` | Compile time | ``ValueError: conditional edge `a` maps key `go` to `__start__`, which is not a valid destination`` |
| An edge names a node that does not exist | Compile time | `ValueError: Found edge ending at unknown node \`ghost\`` |
| No edge leaves `START` | Compile time | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` |
| Static and conditional entry point together | Compile time | `ValueError: a graph cannot combine a static entry point with a conditional entry point` |
| A node uses a reserved name | Compile time | ``ValueError: `__start__` is a reserved node name`` |
| A node name is registered twice | At `add_node` | ``ValueError: Node `a` already present.`` |

The unknown-node case is the only one that does not fail: the router's destination is dropped, the
warning names the node, and the run finishes with the state it already has. The `path_map` form converts
that silent outcome into a `RuntimeError`, which is why a large graph tends to use it.

## The same edges in Rust

Rust has the same three shapes: `add_edge` for static edges, `add_conditional_edges` for routers, and
`Route` as the router's return value. `NodeOutput::goto` is the node-side jump, the equivalent of
`Command(goto=...)`. The whole builder from the compiled routing example reads:

```rust
// examples/routing/native_demo.rs — the complete builder.
use langgraph_rs::{
    END, NodeOutput, Route, RunConfig, START, State, StateGraph, StateSchema, reducers,
};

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
        .add_node("fast", |_state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", "quick answer")
                .set("trace", json!(["fast"])))
        })
        .add_node("slow", |_state: &DemoState| {
            Ok(NodeOutput::new()
                .set("answer", "researched answer")
                .set("trace", json!(["slow"])))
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

Three details of that excerpt carry over to every Rust graph: `Route::node(name)` is the router result,
`NodeOutput::goto(END)` ends the run from inside a node without a router, and the router returns
`Result<Route>` so a failing decision is an error rather than a panic. `Route` also offers
`Route::nodes([..])` for a fan-out, `Route::end()` for a stop, and `Route::sends([..])` for dynamic
fan-out, which is the subject of [Use Send and Command](send-command.md).

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Relying on edge order to sequence parallel branches | Both targets run in the same super-step | Add a dependency edge or a join barrier |
| Several plain edges into one node across unequal branches | The node runs once per super-step, so more than once | Use `add_edge([sources], target)` |
| A router that returns nothing (an empty list or a falsy value) | The branch ends early | Return `END` explicitly |
| A loop with no exit condition | `GraphRecursionError` after 10007 super-steps | Make the router test a counter or a state flag |
| A node returns the state it received | Every channel is written again, so an accumulating channel doubles | Return only the channels that changed |
| A conditional and a static entry point | Compile error | Keep one entry declaration |
| A `path_map` key the router never returns | The map entry is unused, and the real key fails at run time | Keep the key set in one place |
| Expecting a per-run budget to persist | `RunConfig` applies to that run only | Compile the graph with the default budget |

## Next steps

- [Use Send and Command](send-command.md) — Route with a state update (`Command`) or fan out with `Send`
- [Configure nodes](nodes.md) — Runtime context, retries, timeouts, error handlers and caching
- [Visualize your graph](visualize.md) — Render the graph as Mermaid, PNG or DOT
