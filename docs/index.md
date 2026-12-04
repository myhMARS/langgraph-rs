# langgraph-rs

<p class="subtitle">A Rust implementation of the LangGraph runtime with Python bindings.</p>

**A Rust implementation of LangGraph's runtime** — a synchronous, state-graph engine for
orchestrating LLM agents and workflows.

- Nodes are ordinary functions (`Fn(&State) -> Result<NodeOutput>` in Rust, `def node(state)` in Python).
- The engine merges channel writes, evaluates conditional edges, checkpoints between
  supersteps, and can pause for a human and resume where it stopped.
- No hidden globals in the default path; async is opt-in (`AsyncStateGraph` / the `async` feature).
- Python bindings ship with it: `import langgraph_rs` replaces `import langgraph` (API aligned
  with LangGraph 1.2.25).

## How a run proceeds

One invocation seeds the channels from the input, then repeats a super-step until no task remains.

```mermaid
flowchart LR
    input["input state"] --> seed["seed channels"]
    seed --> step["run scheduled nodes"]
    step --> merge["merge writes<br/>through the reducers"]
    merge --> route{"any node left?"}
    route -- yes --> step
    route -- no --> output["final state"]
```

Every arrow between `merge` and `step` is one super-step, and the recursion limit counts them rather
than node executions.

## Install

Rust (`Cargo.toml`):

```toml
[dependencies]
langgraph-rs = "0.1"
```

Python: the extension must be built in **release** mode, then assembled into an importable package.

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release     # produces target/python/langgraph_rs
$env:PYTHONPATH = "<repo>\target\python"
```

## Minimal example (Python)

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"value": 0}, {"configurable": {"thread_id": "t1"}}))
```

Switching from LangGraph is an import-only change: `from langgraph...` → `from langgraph_rs...`.

## Capabilities

- **Graph API** — state declared as channels with merge rules, nodes as plain functions, static and
  conditional edges, parallel super-steps, `Send` fan-out and `Command` routing.
- **Persistence** — every super-step can be checkpointed to memory, SQLite, Redis or Postgres;
  threads are inspectable and resumable.
- **Interrupts** — pause inside a node, inspect or edit the state, then resume with the answer.
- **Memory** — checkpointers keep per-thread state; stores keep cross-thread data.
- **Streaming** — state updates, custom events, model tokens, task records and checkpoints.
- **Time travel** — replay from any checkpoint or fork a thread with modified state.

## Documentation map

The pages below are ordered the way the navigation is: start at the top, work down.

| Page | Contents |
|---|---|
| [Overview](index.md) | What it is, install, minimal example, capabilities |
| [Installation](getting-started/installation.md) | Requirements, feature flags, the Python build |
| [Quickstart](getting-started/quickstart.md) | A first graph, step by step, in Rust and Python |
| [Persistence](guides/persistence/index.md) | Checkpoints for a thread, stores for data that outlives it |
| [Checkpointers](guides/persistence/checkpointers.md) | Savers, threads, `get_state`, durability, LangGraph interop |
| [Stores](guides/persistence/stores.md) | Cross-thread key/value memory with namespaces and search |
| [Fault tolerance](guides/fault-tolerance.md) | Retries, timeouts, error handlers, what survives a failure |
| [Memory](guides/memory.md) | Short-term thread memory vs long-term store memory |
| [Streaming](guides/streaming.md) | The stream modes and their chunk shapes |
| [Event streaming](guides/event-streaming.md) | A run object with typed projections |
| [Interrupts](guides/interrupts.md) | Pause inside a node, resume with an answer |
| [Time travel](guides/time-travel.md) | History, replay, forks |
| [Subgraphs](guides/subgraphs.md) | A compiled graph as a node |
| [Workflows and agents](guides/workflows-and-agents.md) | Six orchestration shapes, each a complete program |
| [Thinking in the Graph API](guides/thinking-in-graph-api.md) | Five decisions before you write a graph |
| [Build checklist](guides/graph-api/checklist.md) | The same decisions as a per-page checklist |
| [Graph API](guides/graph-api/index.md) | Overview — state, nodes, edges, super-steps |
| [Define and update state](guides/graph-api/state.md) | Channels, reducers, messages, schema layers |
| [Build sequences, branches, and loops](guides/graph-api/control-flow.md) | Static and conditional edges, the recursion limit |
| [Use `Send` and `Command`](guides/graph-api/send-command.md) | Fan-out with per-task input, routing with an update |
| [Configure nodes](guides/graph-api/nodes.md) | Runtime context, retries, timeouts, caching |
| [Visualize your graph](guides/graph-api/visualize.md) | Mermaid, PNG and DOT output |
| [Functional API](guides/functional-api.md) | `@entrypoint` and `@task` |
| [Async](guides/async.md) | `async def` nodes and the async API |
| [Cooperative stop](guides/cooperative-stop.md) | Stopping a run at a super-step boundary |
| [Examples](examples/index.md) | Ten complete programs, one page each |
| [Case studies](case-studies.md) | Six runnable programs and the guide behind each |
| [LangGraph comparison](comparison/index.md) | The same programs written against both libraries |
| [Architecture](architecture.md) | Module map, the super-step algorithm, checkpoint model |
| [Application structure](guides/application-structure.md) | State, nodes, wiring and the build entry point |
| [Test](guides/testing.md) | Nodes, graphs, checkpoints, interrupts and failures |
| [Backward compatibility](guides/backward-compatibility.md) | What a graph change does to a paused thread |
| [Run a local server](guides/local-server.md) | Exposing a graph over HTTP |
| [Frontend integration](guides/frontend.md) | Stream modes a UI subscribes to |
| [Custom stream channels](guides/custom-stream-channels.md) | Progress and partial results outside the state |
| [Studio and chat UIs](guides/studio.md) | Chat and Studio integration through HTTP |
| [Deployment](guides/deployment.md) | Feature flags, static SQLite, wheels |
| [Observability](guides/observability.md) | Stream modes, checkpoint history, Rust trace sinks |
| [Compatibility](compatibility.md) | The migration path and the remaining differences |
| [Performance](performance-report.md) | Method, optimisations and results |
| [Performance](performance-audit.md) | The audit behind the numbers |
| [FAQ](faq.md) | Short answers to recurring questions |
| [License](license.md) | MIT and third-party licences |
| [Contributing](contributing/index.md) | Build, layout, the four gates |

## How these docs are verified

- Every Python snippet on the site is executed by `python/check_docs_snippets.py` in CI; a snippet
  that stops working fails the build. Locally: `python python/check_docs_snippets.py`.
- `python/check_docs_structure.py` guards the shape of the site: every nav entry resolves, every title
  matches its nav label, every page has a Chinese counterpart and a subtitle, and no page is orphaned.
- The [LangGraph comparison](comparison/index.md) is checked twice over: each half runs on its own, and
  `python/check_docs_parity.py` requires both halves to print byte-identical output.
- The Rust quickstart is included verbatim from `examples/quickstart/docs_snippet.rs`, which is a
  compiled example (`cargo run --example docs_quickstart`), so it cannot drift from the code.
- Every other Rust snippet is an excerpt and says so in a comment, pointing at the compiled example
  it comes from.

## Verification

The repository ships three layers of verification: the Python test suite, parity scenarios
diffed against real LangGraph 1.2.25, and `examples/` with three equivalent implementations per
feature (LangGraph / Python bindings / native Rust) plus a comparison script.

```powershell
python -m unittest discover -s python\tests
python benchmarks\parity.py
python examples\quickstart\compare.py --check-only
```