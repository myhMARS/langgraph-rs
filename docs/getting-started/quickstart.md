# Quickstart

<p class="subtitle">Build a counter graph that loops until it reaches a target.</p>

Build a counter graph that loops until it reaches a target, in both languages. Later pages build on
this one.

## The graph we build

Four steps, one node, one edge each way: the smallest graph that still exercises state, a node and
the entry and exit sentinels.

```mermaid
flowchart LR
    start(["START"]) --> add["add one<br/>state.value + 1"]
    add --> finish(["END"])
```

The sections below build it one piece at a time.

## Prerequisites

- Rust 1.85+ (edition 2024) for the crate, Python 3.12+ for the bindings.
- A C toolchain (MSVC on Windows, `build-essential` on Linux, Xcode CLT on macOS).

## Setup

```bash
cargo add langgraph-rs serde --features serde/derive
cargo add serde_json
```

!!! note "Python needs a release build"

    Build the extension in release mode and assemble the package (details in
    [Installation](installation.md)):

    ```powershell
    cargo build --release --features "python python-async sqlite redis msgpack"
    python python/build_package.py --release
    $env:PYTHONPATH = "<repo>\target\python"
    ```

The numbered steps build one file: each block below is a fragment of it, and the complete
program is at the end.

## 1. Define the state

State is a set of channels. `last_value` keeps the newest write; `append` accumulates.

```python { .docs-fragment }
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value", "steps": "append"})
```

In Rust the same state is a typed struct whose `State::schema` declares the channels:

```rust { .docs-fragment }
use langgraph_rs::{State, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Counter {
    count: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("count")
    }
}
```

## 2. Add a node

A node reads the state and returns *writes* — not a mutated state.

```python { .docs-fragment }
graph.add_node("increment", lambda state: {
    "count": state["count"] + 1,
    "steps": [f"count={state['count'] + 1}"],
})
```

```rust { .docs-fragment }
.add_node("increment", |state: &Counter| {
    Ok(NodeOutput::new().set("count", state.count + 1))
})
```

## 3. Wire the edges

Node functions are plain callables, so the node needs no decorator.

```python { .docs-fragment }
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["count"] < 3 else lg.END
)
```

```rust { .docs-fragment }
.set_entry_point("increment")
.add_conditional_edges("increment", |state: &Counter| {
    Ok(if state.count < 3 { Route::node("increment") } else { Route::end() })
})
```

## 4. Compile and run

```python { .docs-fragment }
app = graph.compile()
print(app.invoke({"count": 0, "steps": []}))
# {'count': 3, 'steps': ['count=1', 'count=2', 'count=3']}
```

## 5. Add a checkpointer

Without a checkpointer the graph is stateless: nothing is persisted and `interrupt()` has nothing to
resume from.

```python { .docs-fragment }
config = {"configurable": {"thread_id": "demo"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"count": 0, "steps": []}, config)
print([row.metadata["step"] for row in app.get_state_history(config)])
```

## Full code example

```python title="Python"
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value", "steps": "append"})
graph.add_node("increment", lambda state: {
    "count": state["count"] + 1,
    "steps": [f"count={state['count'] + 1}"],
})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["count"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"count": 0, "steps": []}))
# {'count': 3, 'steps': ['count=1', 'count=2', 'count=3']}
```

```rust title="examples/quickstart/docs_snippet.rs"
--8<-- "examples/quickstart/docs_snippet.rs"
```

Switching an existing LangGraph program is an import-only change:

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## What the engine did

1. `invoke` wrote the input through the channels' reducers and produced the first super-step.
2. `increment` ran, returning a *write* (`{"count": 1, ...}`); the engine merged it into the channel.
3. The conditional edge was evaluated after the merge; it routed back until `count` reached 3.
4. With no work left, the run finished and returned the final state.

Each step between two sets of nodes is a **super-step** — the unit that gets checkpointed, streamed
and interrupted. See [Architecture](../architecture.md) for the full loop.

## Next steps

- [Architecture](../architecture.md) — Module map, the super-step algorithm and the checkpoint model
- [Overview](../guides/graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](../guides/graph-api/checklist.md) — The decisions a working graph needs, as a checklist
