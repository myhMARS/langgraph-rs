# langgraph-rs

**A Rust implementation of LangGraph's runtime** — a synchronous, state-graph engine for
orchestrating LLM agents and workflows.

- Nodes are ordinary functions (`Fn(&State) -> Result<NodeOutput>` in Rust, `def node(state)` in Python).
- The engine merges channel writes, evaluates conditional edges, checkpoints between
  supersteps, and can pause for a human and resume where it stopped.
- No hidden globals in the default path; async is opt-in (`AsyncStateGraph` / the `async` feature).
- Python bindings ship with it: `import langgraph_rs` replaces `import langgraph` (API aligned
  with LangGraph 1.2.22).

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

## Documentation

| Page | Contents |
|---|---|
| [Getting started](getting-started/quickstart.md) | Installation and a first graph in Rust and Python |
| [LangGraph comparison](comparison/index.md) | Ten programs written against both libraries, executed side by side |
| [Guides](guides/state-and-channels.md) | State and channels, routing, interrupts, streaming, persistence, subgraphs, store, async, cooperative stop |
| [Examples](examples/index.md) | Ten runnable snippets: state, reducers, routing, interrupts, streaming, checkpoints, `Send`, store, async, cooperative stop |
| [Architecture](architecture.md) | Module map, the superstep algorithm, microkernel and hexagonal layout |
| [Compatibility](compatibility.md) | Migration steps, per-feature alignment, **current known differences** |
| [Performance](performance-report.md) | Measurement method, optimisations, results |
| [Performance audit](performance-audit.md) | Optimisations considered and why they were not applied |
| [Contributing](contributing/index.md) | Build, the four gates, layout and what a change needs |
| [FAQ](faq.md) | Short answers to the questions the issues keep asking |
| [Rust API reference](https://myhmars.github.io/langgraph-rs/api/langgraph_rs/index.html) | Generated `cargo doc` for the engine |
| [License](license.md) | MIT |

## How these docs are verified

- Every Python snippet on the site is executed by `python/check_docs_snippets.py` in CI; a snippet
  that stops working fails the build. Run it yourself with `python python/check_docs_snippets.py`.
- The [LangGraph comparison](comparison/index.md) is checked twice over: each half runs on its own, and
  `python/check_docs_parity.py` requires both halves to print byte-identical output.
- The Rust quickstart is included verbatim from `examples/quickstart/docs_snippet.rs`, which is a
  compiled example (`cargo run --example docs_quickstart`), so it cannot drift from the code.
- Every other Rust snippet is an excerpt and says so in a comment, pointing at the compiled example
  it comes from.

## Verification

The repository ships three layers of verification: the Python test suite, parity scenarios
diffed against real LangGraph 1.2.22, and `examples/` with three equivalent implementations per
feature (LangGraph / Python bindings / native Rust) plus a comparison script.

```powershell
python -m unittest discover -s python\tests
python benchmarks\parity.py
python examples\quickstart\compare.py --check-only
```