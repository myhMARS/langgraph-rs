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

<figure class="dg">
--8<-- "snippets/diagrams/run-loop.svg"
<figcaption><strong>Figure 1.</strong> An invocation seeds the channels, then repeats the step → merge → route cycle until no task is scheduled.</figcaption>
</figure>

Each arrow from `route` back to `run scheduled nodes` is one super-step, and the recursion limit counts
those steps rather than node executions.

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

<!-- docs-map:start -->

### Get started

- **[Installation](getting-started/installation.md)** — Requirements, the feature flags, and how the Python extension is assembled
- **[Quickstart](getting-started/quickstart.md)** — Build a counter graph that loops until it reaches a target
- **[Architecture](architecture.md)** — Module map, the super-step algorithm and the checkpoint model

### Graph API

- **[Graph API](guides/graph-api/index.md)** — Model a workflow as state, nodes and edges
- **[Build checklist for the Graph API](guides/graph-api/checklist.md)** — The decisions a working graph needs, as a checklist
- **[Define and update state](guides/graph-api/state.md)** — Declare channels, reducers, messages and schema layers
- **[Build sequences, branches, and loops](guides/graph-api/control-flow.md)** — Sequences, branches, loops and the recursion limit
- **[Use Send and Command](guides/graph-api/send-command.md)** — Route with a state update (`Command`) or fan out with `Send`
- **[Configure nodes](guides/graph-api/nodes.md)** — Runtime context, retries, timeouts, error handlers and caching
- **[Visualize your graph](guides/graph-api/visualize.md)** — Render the graph as Mermaid, PNG or DOT

### Capabilities

- **[Memory](guides/memory.md)** — Short-term thread memory versus long-term store memory
- **[Time travel](guides/time-travel.md)** — Inspect a thread's history, replay from a checkpoint, or fork it
- **[Streaming](guides/streaming.md)** — Stream state updates, custom events, model tokens and tool calls
- **[Event streaming](guides/event-streaming.md)** — A run object with typed projections instead of raw chunks
- **[Custom stream channels](guides/custom-stream-channels.md)** — Progress and partial results that stay out of the state
- **[Interrupts](guides/interrupts.md)** — Pause inside a node, inspect the state, resume with an answer
- **[Subgraphs](guides/subgraphs.md)** — Use a compiled graph as a node, with its own namespace
- **[Parallelism](guides/parallelism.md)** — Supersteps, fan-out, joins and `Send`

*Persistence*

- **[Persistence](guides/persistence/index.md)** — Checkpoints for a thread, stores for data that outlives it
- **[Checkpointers](guides/persistence/checkpointers.md)** — Save, inspect and resume a thread's state
- **[Stores](guides/persistence/stores.md)** — Cross-thread key/value memory with namespaces and search

### Reliability

- **[Fault tolerance](guides/fault-tolerance.md)** — Retries, timeouts and error handlers for nodes that fail
- **[Cooperative stop](guides/cooperative-stop.md)** — Stop a run at a super-step boundary and keep what completed

### Deployment

- **[Application structure](guides/application-structure.md)** — How to lay out a project that hosts a graph
- **[Test](guides/testing.md)** — Testing nodes, graphs, checkpoints, interrupts and failures
- **[Run a local server](guides/local-server.md)** — Exposing a compiled graph over HTTP without a built-in server
- **[Deployment](guides/deployment.md)** — Building and distributing the native extension
- **[Observability](guides/observability.md)** — Stream modes, checkpoint history and per-node records in Rust
- **[Backward compatibility](guides/backward-compatibility.md)** — Deploying a new graph version without breaking paused threads
- **[Frontend integration](guides/frontend.md)** — The stream modes a user interface subscribes to
- **[Studio and Agent Chat UI](guides/studio.md)** — Integrating with Studio and chat UIs through the HTTP layer

### Patterns

- **[Functional API](guides/functional-api.md)** — Wrap ordinary functions with persistence, interrupts and streaming
- **[Async](guides/async.md)** — Await async nodes, run supersteps concurrently, and cancel safely
- **[Thinking in the Graph API](guides/thinking-in-graph-api.md)** — Five decisions that determine how a graph reads
- **[Workflows and agents](guides/workflows-and-agents.md)** — Six orchestration shapes, each a complete program

### Examples

- **[Examples](examples/index.md)** — Twelve runnable examples covering the documented surface

*Graph basics*

- **[Minimal state graph](examples/minimal-state-graph.md)** — The smallest complete graph: START, one node, END
- **[Channels and reducers](examples/channels-and-reducers.md)** — How writes merge: last value, custom reducers, defaults
- **[Conditional routing](examples/conditional-routing.md)** — A router that sends the run round a loop
- **[Parallelism and Send](examples/parallelism-and-send.md)** — Two nodes in one super-step, then one task per item

*Durable runs*

- **[Checkpoints and time travel](examples/checkpoints-and-time-travel.md)** — Replay a thread and fork it from an earlier step
- **[Memory and stores](examples/memory-store.md)** — Facts that outlive the thread
- **[Pause for human input](examples/interrupts.md)** — Pause a run, then resume it with an answer
- **[Stream a run](examples/streaming.md)** — The same run seen as values, updates and custom chunks
- **[Async nodes](examples/async-nodes.md)** — Awaiting nodes and concurrent super-steps
- **[Stop a run early](examples/cooperative-stop.md)** — Stop at a super-step boundary and keep the completed work

*Agents*

- **[Build a retrieval agent](examples/agentic-rag.md)** — The agent loop where the model decides whether to retrieve
- **[Build a query agent](examples/sql-agent.md)** — The agent loop where the model writes a query instead of searching

### Reference

- **[Case studies](case-studies.md)** — Six runnable programs and the guide behind each
- **[LangGraph comparison](comparison/index.md)** — The same programs written against `langgraph` and `langgraph_rs`
- **[Compatibility](compatibility.md)** — The migration path and the behavioural differences that remain

*Performance*

- **[Performance report](performance-report.md)** — Measurement method, optimisations and current results
- **[Performance audit](performance-audit.md)** — The audit behind the numbers, including reverted experiments

### Project

- **[Contributing](contributing/index.md)** — Build, test, layout and what a change needs
- **[FAQ](faq.md)** — Short answers to the questions that keep coming up
- **[License](license.md)** — MIT, plus the third-party dependency licences

<!-- docs-map:end -->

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
