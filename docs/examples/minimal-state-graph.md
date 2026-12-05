# Minimal state graph

<p class="subtitle">The smallest complete graph: START, one node, END.</p>

A state graph is three things: named channels that hold the state, functions that return writes to
those channels, and edges that decide what runs next. This page builds the smallest useful one — one
channel, one node, two edges — because every later page assumes those three parts and nothing else.

## The problem

The program adds one to a number. The interesting part is the shape around that arithmetic: the
input seeds a channel, a node reads the channel and returns a new value, and the graph hands back the
merged state rather than the node's return value.

<figure class="dg">
--8<-- "snippets/diagrams/ex-minimal-graph.svg"
<figcaption><strong>Figure 1.</strong> One channel, one node and two edges: <code>START</code> feeds <code>inc</code>, <code>inc</code> writes <code>value + 1</code>, and the run ends when no task is left.</figcaption>
</figure>

`START` and `END` are sentinels rather than nodes: an edge from `START` marks an entry point, an edge
to `END` closes a branch. `inc` is the only real node, and it never receives the whole state machine —
only a read-only view of the channels. The merge happens after the node returns, in the channel.

## The program

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))
```

```text
{'value': 1}
```

Three parts carry the behaviour. The mapping `{"value": "last_value"}` declares a channel and its
merge policy: when two writes reach `value` in one super-step, the newest one wins. `add_node` accepts
a plain callable that returns a mapping of writes. `compile()` validates the wiring and freezes the
graph, and the result is the object that `invoke`, `stream`, `get_state` and `resume` work on.

## A second node adds a second super-step

The engine advances in super-steps, not in nodes: one super-step runs every task it scheduled, merges
the writes, and only then consults the edges. A second node therefore adds a second step, and a
second round of merging.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "steps": "append"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1, "steps": ["inc"]})
graph.add_node("double", lambda state: {"value": state["value"] * 2, "steps": ["double"]})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", "double")
graph.add_edge("double", lg.END)

print(graph.compile().invoke({"value": 3, "steps": []}))
```

```text
{'steps': ['inc', 'double'], 'value': 8}
```

`double` reads `4`, the value `inc` wrote, so the two nodes are strictly ordered. Giving both an edge
from `START` instead would put them in one super-step, and the order inside that step would no longer
be defined — which is why the second channel uses `append` rather than `last_value`.

## The same graph in Rust

The native API keeps the same three parts with the types made explicit: a struct is the state, its
`State` implementation is the schema, and nodes are closures that return `NodeOutput`.

```rust
// examples/quickstart/native_demo.rs — the same graph against the native API.
use langgraph_rs::{NodeOutput, Route, RunConfig, StateGraph, StateSchema, reducers};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DemoState {
    count: i64,
    target: i64,
    steps: Vec<String>,
}

impl langgraph_rs::State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("count")
            .last_value("target")
            .with_reducer("steps", reducers::append())
    }
}

fn build() -> langgraph_rs::CompiledGraph<DemoState> {
    StateGraph::<DemoState>::new()
        .add_node("seed", |state: &DemoState| {
            let target = if state.target > 0 { state.target } else { 3 };
            Ok(NodeOutput::new()
                .set("target", target)
                .set("steps", vec!["seed".to_string()]))
        })
        .add_node("increment", |state: &DemoState| {
            Ok(NodeOutput::new()
                .set("count", state.count + 1)
                .set("steps", vec![format!("increment -> {}", state.count + 1)]))
        })
        .set_entry_point("seed")
        .add_edge("seed", "increment")
        .add_conditional_edges("increment", |state: &DemoState| {
            Ok(if state.count < state.target {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .expect("graph compiles")
}
```

Two differences are worth naming. `invoke` takes the whole state (`&DemoState`) rather than a partial
mapping, so the Python call `invoke({"value": 0})` becomes `invoke(&DemoState::default(), …)` when the
struct's `Default` is the starting point. And a node receives `&DemoState`, a borrowed view, so
mutation is impossible by construction rather than by convention.

## Why it works

1. `invoke` seeds the declared channels from the input. A channel the input omits is not in the state a
   node receives, so a node that reads it raises `KeyError`; the reducer supplies its default when the
   first write arrives, which is why an `append` channel starts from `[]`.
2. The scheduler runs every task whose triggers fired. With one edge from `START` that is one task.
3. The node returns `{"value": 1}`; the engine merges that write through the `value` channel, which
   holds a single value, and the newest write wins.
4. No edge leaves `inc` except the one to `END`, so nothing is scheduled and the run returns the
   merged state.

The same sequence explains the output of the two-node program: `inc` runs in the first super-step
(value 3 becomes 4), `double` runs in the second (4 becomes 8), and the `steps` channel accumulated
both writes because `append` merges instead of replacing.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| No edge from `START` | `ValueError: Graph must have an entrypoint: add at least one edge from START to another node` | Add the entry edge before `compile()` |
| Expecting the node's return value | `invoke` returns the merged state, which can differ once several channels exist | Read the channel, not the node |
| Mutating the state argument in place | The change is dropped: a node communicates through its return value | Return a mapping of writes |
| Reading a channel the input did not pass | `KeyError` in the node, because the channel is absent rather than `None` | Pass every channel the first node reads |
| Naming a node `__start__` or `__end__` | ``ValueError: `__start__` is a reserved node name`` | Choose a different node name |
| Editing the graph after `compile()` | The compiled graph is frozen; builder calls apply to the builder | Build and compile once, keep the result |

## Next steps

- [Channels and reducers](channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
