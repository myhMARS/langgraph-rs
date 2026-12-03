# Quick start

A first graph, in both languages. The rest of the site builds on these two snippets.

## Rust

State is any `Clone + Default + Serialize + Deserialize` type whose `State::schema` declares the
channels and how writes merge.

```rust
use langgraph_rs::{NodeOutput, Route, RunConfig, State, StateGraph, StateSchema};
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
        .add_node("increment", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("increment")
        .add_conditional_edges("increment", |state: &Counter| {
            Ok(if state.value < 3 {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .unwrap();

    let output = graph.invoke(&Counter::default(), &RunConfig::new()).unwrap();
    assert_eq!(output.value, 3);
}
```

## Python

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 1}
```

Switching an existing LangGraph program is an import-only change:

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## What the engine did

1. `invoke` wrote the input through the channels' reducers and produced the first superstep.
2. `increment` ran, returning a *write* (`{"value": 1}`); the engine merged it into the channel.
3. The conditional edge was evaluated; it routed back to `increment` until the value reached 3.
4. With no work left, the run finished and returned the final state.

Each step between two sets of nodes is a **superstep** — that is the unit that gets checkpointed,
streamed and interrupted. See [Architecture](../architecture.md) for the full loop.

## Add a checkpointer

Without a checkpointer the graph is stateless: nothing is persisted and `interrupt()` has nothing
to resume from.

```python
import langgraph_rs as lg

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "demo"}}

app.invoke({"value": 0}, config)
print(app.get_state(config).values)          # {'value': 1}
print([row.metadata["step"] for row in app.get_state_history(config)])
```

## Next steps

- [Examples](../examples/index.md) — ten runnable snippets covering the whole surface.
- [State and channels](../examples/index.md#2-channels-and-reducers) — reducers, topics, messages, barriers.
- [Interrupts](../examples/index.md#4-interrupts-and-resume-hitl) — pause a run, collect input, resume it.
- [Compatibility](../compatibility.md) — what matches LangGraph exactly and what does not.