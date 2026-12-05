# Channels and reducers

<p class="subtitle">How writes merge: last value, custom reducers, defaults.</p>

A channel is a named slot in the state plus a rule for what happens when a write arrives. That rule is
the reducer, and it is what makes parallel writes safe: two nodes in one super-step may both write the
same channel, and the reducer decides whether the result concatenates, sums, keeps the newest or
refuses to merge at all.

## The problem

Two nodes run in the same super-step and both write `items` and `total`. Without a merge rule the
engine has two answers for one channel and cannot continue, so each channel needs a policy before the
graph can compile a run. The program below gives the two channels different policies and reads the
merged result in a third node.

<figure class="dg">
--8<-- "snippets/diagrams/ex-reducer-merge.svg"
<figcaption><strong>Figure 1.</strong> <code>left</code> and <code>right</code> run in one super-step; <code>items</code> merges by appending, <code>total</code> by keeping the larger value, and <code>note</code> has a single writer, so the default last-value rule is enough.</figcaption>
</figure>

The merge happens per channel, after every task of the step has returned. `left` and `right` never see
each other's writes: each receives the state as it was when the step began, and the reducers reconcile
the two answers afterwards. That is why the append order is a property of the merge rather than of the
node code.

## The program

```python
import langgraph_rs as lg


def append(left, right):
    return (left or []) + (right or [])


def merge_max(left, right):
    return max(left or 0, right or 0)


graph = lg.StateGraph({"items": append, "total": merge_max, "note": "last_value"})
graph.add_node("left", lambda state: {"items": ["left-1", "left-2"], "total": 3})
graph.add_node("right", lambda state: {"items": ["right-1", "right-2"], "total": 7})
graph.add_node(
    "summarize",
    lambda state: {"note": f"{len(state['items'])} items, total={state['total']}"},
)
graph.add_edge(lg.START, "left")
graph.add_edge(lg.START, "right")
graph.add_edge("left", "summarize")
graph.add_edge("right", "summarize")
graph.add_edge("summarize", lg.END)

state = graph.compile().invoke({"items": [], "total": 0, "note": ""})
print(sorted(state["items"]), state["total"], state["note"])
```

```text
['left-1', 'left-2', 'right-1', 'right-2'] 7 4 items, total=7
```

`items` keeps both writes because `append` returns their concatenation. `total` keeps `7` because
`merge_max` keeps the larger value. `note` is written only by `summarize`, so the default `last_value`
policy never has to choose. Both edges out of `START` also make `summarize` a join: it runs once, in
the next super-step, after both parents have written.

## What happens without a reducer

The default policy for an unannotated channel is `last_value`, which accepts one write per super-step.
A second write in the same step is an error rather than a silent loss.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"value": 0})
except Exception as error:
    print(type(error).__name__)
```

```text
InvalidUpdateError
```

The error text names the channel and asks for a reducer: `At key 'value': Can receive only one value
per step. Use an Annotated key to handle multiple values.` The table below lists where this error can
come from and what to do about it.

## The same graph in Rust

The native schema declares the same three channels; the custom reducer is a closure over two JSON
values, and `reducers::append()` is the prebuilt equivalent of the Python `append` function.

```rust
// examples/state_reducers/native_demo.rs — the same channels against the native API.
use langgraph_rs::{
    NodeOutput, Reducer, RunConfig, START, State, StateGraph, StateSchema, reducers,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DemoState {
    items: Vec<String>,
    total: i64,
    note: String,
}

impl State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .with_reducer("items", reducers::append())
            .with_reducer(
                "total",
                Reducer::new(|current: &Value, incoming: &Value| {
                    let left = current.as_i64().unwrap_or(0);
                    let right = incoming.as_i64().unwrap_or(0);
                    Ok(json!(left.max(right)))
                }),
            )
            .last_value("note")
    }
}
```

`Reducer::new` receives the stored value and the incoming value as `&Value`, which is why the closure
unwraps both before comparing them. The Python binding takes the same two arguments as plain objects,
so a reducer ports between the two APIs as a signature change rather than a redesign.

## Why it works

| Channel kind | Merges by | Default value |
|---|---|---|
| `last_value` | Keeping the newest write; two writes in one step are an error | `None` |
| `append` | Concatenating the arrays | `[]` |
| Custom callable | Returning whatever the function returns | None |
| `add_messages` | Merging by message id, honouring `RemoveMessage` | `[]` on first write |

1. `invoke` seeds the channels from the input; a channel the input omits starts from its reducer's
   default when a node first writes it, which is why an `append` channel begins as `[]`.
2. Both `left` and `right` run in the first super-step with the seeded state.
3. Each returned mapping is applied channel by channel: `items` through `append`, `total` through
   `merge_max`, and nothing writes `note`.
4. `summarize` runs in the second super-step because it has two incoming edges, so it observes the
   merged values of both writes — `4` items and `7`.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| Two writers on a `last_value` channel | `InvalidUpdateError` at run time | Declare a reducer for that channel |
| Depending on the merge order of two parallel writes | The landing order is an implementation detail | Sort before comparing across engines |
| A reducer that changes the channel's type | The next node reads a different shape than the schema promised | Keep the reducer's return type stable |
| Reading another channel inside a reducer | The reducer sees one stored value and one write | Merge the two arguments and nothing else |
| Treating `{"k": "append"}` as LangGraph API | The mapping literal is an extension of this package | Use `TypedDict` with `Annotated[int, operator.add]` for a portable declaration |

## Next steps

- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
- [Parallelism and Send](parallelism-and-send.md) — Two nodes in one super-step, then one task per item
- [Checkpoints and time travel](checkpoints-and-time-travel.md) — Replay a thread and fork it from an earlier step
