# Application structure

<p class="subtitle">How to lay out a project that hosts a graph.</p>

A graph is a value, not a framework: a function builds it, `compile()` freezes it, and the rest of the
program calls the result. The layout below keeps that value reachable from the process entry point, the
tests and any HTTP layer, without duplicating the wiring. It is a convention, not a requirement.

## The shape of the application

Four pieces carry the weight: the state declaration, the node functions, the wiring, and one build entry
point that returns the compiled graph.

<figure class="dg">
--8<-- "snippets/diagrams/app-module-map.svg"
<figcaption><strong>Figure 1.</strong> Callers — the process, the test suite, an HTTP handler — reach one <code>build_graph()</code>, which assembles the state module, the node modules and the tool module into a compiled graph.</figcaption>
</figure>

Reading the diagram left to right: the callers never see `add_node` or `add_edge`; they see the function
that does. The state module is shared by the nodes, the checkpointer and the callers, which is why it lives
on its own. The node modules hold one function per step and import nothing from the wiring, so a node test
needs no graph. The compiled value sits at the end of the arrow chain: built once, kept, and handed to
whoever needs it.

## State, nodes and wiring

The state is a declaration, the nodes are functions of that state, and the wiring is the only place that
knows the order. A Python module can keep all three in separate files and still read as one program.

```python
from typing import TypedDict

import langgraph_rs as lg


class AppState(TypedDict, total=False):
    question: str
    answer: str


def answer(state):
    return {"answer": state["question"] + "!"}


def build_graph(checkpointer=None):
    graph = lg.StateGraph(AppState)
    graph.add_node("answer", answer)
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)


print(build_graph().invoke({"question": "why"}))                       # {'answer': 'why!', ...}
print(
    build_graph(lg.InMemorySaver()).invoke(
        {"question": "why"}, config={"configurable": {"thread_id": "demo"}}
    )
)                                                                      # the same, now checkpointer-backed
```

Three properties follow from the shape. `build_graph` takes its collaborators as arguments, so a test
passes `InMemorySaver()` and production passes a durable saver. The node function is importable on its own,
so it can be called with a dictionary and asserted on without a graph. And the state declaration is the
single place a channel is named: adding a channel to `AppState` is one edit, not one per caller.

## The build entry point

`build_graph` is the seam between the wiring and everything else. Two rules keep it useful.

1. **Return the compiled graph, not the builder.** A caller that receives a `StateGraph` can add nodes to
   it; a caller that receives a `CompiledGraph` can only run it.
2. **Take the collaborators as parameters.** A checkpointer, a store and a cache are arguments, so the
   function has no hidden global state and a test can substitute any of them.

Compiling validates the wiring — an entry point exists, every edge target is a known node — so the work is
worth doing once. Build the graph at startup or at import, keep the compiled value, and pass it to the
request handler. A graph rebuilt per request repeats that validation and throws the result away.

## Start-up and configuration

The build entry point is also where the deployment's choices enter the program. Read the configuration once,
choose the collaborators, and pass them in; nothing below `build_graph` reads the environment.

```python
import os

import langgraph_rs as lg


def build_graph(checkpointer=None):
    graph = lg.StateGraph({"question": "last_value", "answer": "last_value"})
    graph.add_node("answer", lambda state: {"answer": state["question"] + "!"})
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)


def checkpointer_from_env():
    path = os.environ.get("GRAPH_DB")
    return lg.SqliteSaver(path) if path else lg.InMemorySaver()


app = build_graph(checkpointer_from_env())
print(app.has_checkpointer())                                      # True

config = {"configurable": {"thread_id": "startup"}}
print(app.invoke({"question": "why", "answer": ""}, config)["answer"])     # why!
```

Two consequences are worth naming. A test that calls `build_graph(lg.InMemorySaver())` never touches the
environment, so it cannot connect to a production database by accident. And the process has one saver for its
whole lifetime, so the connection pool is opened once rather than per request. A graph compiled with a saver
needs a thread id on every call, which is why the caller keeps one.

## The Rust layout

The crate keeps the same separation, with modules instead of files. `main.rs` owns the process, `graph.rs`
owns the wiring, `state.rs` owns the schema, and `nodes/` holds one function per step.

```
src/
  main.rs            # start the process, call build_graph, invoke
  graph.rs           # build_graph() -> Result<CompiledGraph<AppState>>
  state.rs           # the state struct + StateSchema
  nodes/
    mod.rs
    answer.rs
  tools.rs           # tool functions
```

The example that CI compiles is the same program in one file, with the module boundaries drawn by comments:

```rust
--8<-- "examples/app_structure/docs_snippet.rs"
```

It is registered in `Cargo.toml` as `docs_app_structure`, so `cargo run --example docs_app_structure` runs
it and a change to the API breaks the build instead of the page.

## Where each piece belongs

| Piece | Home | Why |
|---|---|---|
| State declaration | `state.py` / `state.rs` | Read by the nodes, the checkpointer and the callers |
| Node functions | `nodes/` | Each is a function of the state and is tested alone |
| Wiring (`add_node`, `add_edge`) | `graph.py` / `graph.rs` | One place shows the control flow |
| Tools | `tools.py` / `tools.rs` | Registered once and reused by `ToolNode` |
| Build entry point | `build_graph(...)` | The tests and the process call the same function |
| Process start-up | `main.py` / `main.rs` | Reads configuration, opens the backend, compiles once |

## When the graph grows

Growth takes one of three shapes, and each has a different home in the layout.

| Growth | Arrangement | What stays separate |
|---|---|---|
| A reusable sub-flow inside one workflow | A subgraph added by `build_graph` | Its own nodes; the parent's run drives it |
| A second, unrelated workflow | A second `build_graph`, compiled once | Its own thread ids and its own compiled value |
| One graph per tenant | A factory that takes the tenant's saver | The saver and the configuration, not the wiring |

The first shape is the one that keeps `build_graph` readable: the child is compiled by its own function and
added by the parent, so neither function knows the other's nodes. The second is the answer to a state flag that
selects between two workflows — two entry points are cheaper than every node carrying a branch.

## Sizing rules

- One graph per workflow. A second, unrelated workflow is a second `build_graph`, not more nodes behind a
  mode flag in the state.
- A reusable sub-flow becomes a subgraph, not a copied set of nodes.
- Three or more nodes sharing a helper usually means the helper belongs in its own module.
- A node that needs the thread id or the store reads it from the runtime, not from a global.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Compiling inside the request handler | Every request revalidates the wiring | Compile once at start-up |
| Wiring spread over several functions | The control flow has no single home | Keep `add_node` and `add_edge` in `build_graph` |
| A module-level `StateGraph` that is never compiled | Callers see a half-built graph | Return the compiled value from the entry point |
| Opening a database at import time | A test import connects to production | Open the backend in the entry point, pass it in |
| A node that imports the wiring module | A cycle appears as soon as a second graph exists | Nodes import the state only |
| Two workflows behind one state flag | Every node grows a branch | A second `build_graph` |

## Next steps

- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
- [Run a local server](local-server.md) — Exposing a compiled graph over HTTP without a built-in server
- [Deployment](deployment.md) — Building and distributing the native extension
