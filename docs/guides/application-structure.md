# Application structure

<p class="subtitle">How to lay out a project that hosts a graph.</p>

A graph is a value, not a framework: it is built by a function, compiled once, and passed to whatever
calls it. The structure below is one that stays readable as a graph grows; it is a convention, not a
requirement.

## Where each piece lives

```mermaid
flowchart TB
    entry["build_graph()<br/>the single entry point"] --> state["state schema<br/>channels and types"]
    entry --> nodes["nodes/<br/>one function per step"]
    entry --> wiring["add_node / add_edge<br/>the control flow"]
    nodes --> tools["tools<br/>registered once"]
    tests["tests"] --> entry
    app["the application"] --> entry
```

Tests and the application call the same `build_graph`, which is why a test never needs to know how the
graph is wired.

## Rust

```
src/
  main.rs            # build the graph, call invoke
  graph.rs           # build_graph() -> Result<Graph<State>>
  state.rs           # the state struct + StateSchema
  nodes/
    mod.rs
    retrieve.rs
    answer.rs
  tools.rs           # tool functions
```

`graph.rs` owns the wiring; nodes live in their own modules and stay testable on their own.

```rust
--8<-- "examples/app_structure/docs_snippet.rs"
```

The example above is compiled by CI (`cargo run --example docs_app_structure`) and included here
verbatim.

Build the graph once at startup and reuse the compiled value; compiling per request throws the work
away and, with a checkpointer, re-opens the backend.

## Python

```
app/
  __init__.py
  graph.py           # build_graph() -> CompiledStateGraph
  state.py           # the state schema
  nodes.py           # node functions
  tools.py           # tool functions
tests/
  test_graph.py
```

```python { .docs-fragment }
# state.py
from typing import TypedDict

class AppState(TypedDict, total=False):
    question: str
    answer: str
```

```python { .docs-fragment }
# graph.py
import langgraph_rs as lg

from .nodes import answer
from .state import AppState


def build_graph(checkpointer=None):
    graph = lg.StateGraph(AppState)
    graph.add_node("answer", answer)
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)
```

`build_graph` takes its collaborators as arguments (checkpointer, store, cache) instead of reading
globals: tests then pass an `InMemorySaver`, production passes the real backend.


## The same layout, runnable

The two blocks above are module listings. Inlined, the same code runs:

```python
import langgraph_rs as lg


def answer(state):
    return {"answer": state["question"] + "!"}


graph = lg.StateGraph({"question": "last_value", "answer": "last_value"})
graph.add_node("answer", answer)
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)

app = graph.compile()
print(app.invoke({"question": "why", "answer": ""}))     # {'question': 'why', 'answer': 'why!'}
```

## Where each piece belongs

| Piece | Home | Why |
|---|---|---|
| State schema | `state.py` / `state.rs` | Read by nodes, the checkpointer and the callers |
| Node functions | `nodes/` | Each is a function of the state, tested alone |
| Wiring (`add_node`, `add_edge`) | `graph.py` / `graph.rs` | One place to see the control flow |
| Tools | `tools.py` / `tools.rs` | Registered in one place, reused by `ToolNode` |
| Build entry point | `build_graph(...)` | Tests and the application call the same function |

## Sizing rules

- One graph per workflow. A second, unrelated workflow is a second `build_graph`, not more nodes with a
  mode flag in the state.
- A reusable sub-flow becomes a subgraph, not a copied set of nodes.
- Three or more nodes sharing a helper usually means the helper belongs in its own module.

## Next steps

- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
