# Installation

<p class="subtitle">Requirements, feature flags, and how the Python extension is assembled.</p>

## From crate to importable package

Two artefacts are produced: the Rust library for native use, and the assembled Python package the
extension is imported from.

```mermaid
flowchart LR
    src["src/ (Rust)"] --> cargo["cargo build<br/>--features python ..."]
    cargo --> dll["target/release<br/>the compiled extension"]
    dll --> assemble["build_package.py"]
    shim["python/langgraph_rs<br/>the shim"] --> assemble
    assemble --> package["target/python/langgraph_rs<br/>shim + extension"]
    package --> import["import langgraph_rs"]
```

The shim is not optional: `import langgraph_rs` resolves the package, and the package loads the
compiled module from inside itself.

## Requirements

- **Rust 1.85+** (the crate uses edition 2024).
- **Python 3.12+** for the bindings; the extension is a `cdylib` built with PyO3 0.29.
- A C toolchain (MSVC on Windows, `build-essential` on Linux, Xcode CLT on macOS).
- SQLite, Redis or Postgres are optional: only the enabled features require them.

## Rust

```toml
[dependencies]
langgraph-rs = "0.1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

Features (all optional):

| Feature | Adds |
|---|---|
| `async` | Tokio adapter: `AsyncStateGraph`, async nodes, async savers |
| `sqlite` | `SqliteSaver`, `SqliteStore`, `SqliteCache`; links the system SQLite |
| `sqlite-bundled` | The same, with SQLite compiled into the extension — no system library needed |
| `redis` | `RedisSaver`, `RedisStore`, `RedisCache` |
| `postgres` | `PostgresSaver`, `PostgresStore` |
| `msgpack` | LangGraph-compatible MessagePack checkpoint bytes |
| `python` | PyO3 bindings (`langgraph_rs`) |
| `python-async` | `AsyncStateGraph` and async helpers on the Python side |

The bindings carry an async twin of every compiled graph, so `python` enables the Tokio runtime;
`python-async` adds the PyO3 bridge that drives it from `ainvoke` / `astream`. A build without the
bridge still imports and runs synchronous graphs: `AsyncStateGraph(...)` and a node that returns a
coroutine both raise an error naming the missing feature. The published wheel enables both.

```bash
cargo build --release --features "async sqlite msgpack"
```

## Python

The bindings are a native extension plus a pure-Python package. The package implements LangGraph's
API on top of `langchain-core` types (`BaseMessage`, `RunnableConfig`, `BaseCallbackHandler` and the
graph-rendering helpers), so `langchain-core` is a runtime dependency:

```bash
pip install "langchain-core>=0.3.11"     # or: uv add langchain-core
```

Without it, `import langgraph_rs` raises an `ImportError` that names the missing package. The engine
itself is Rust: `langchain-core` supplies the Python-side types the compatibility surface is written
in terms of, not the execution.

Both parts are assembled by a helper script. **Always build in release mode** — a debug build of the engine is 4–5× slower, which
makes every benchmark and timing-sensitive test meaningless.

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release      # writes target/python/langgraph_rs
# or add --inplace to also copy the extension into python/langgraph_rs, so importing the source
# tree directly (a stray PYTHONPATH=<repo>/python, an IDE source root) works as well
$env:PYTHONPATH = "<repo>\target\python"
```

```python
import langgraph_rs
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.checkpoint.memory import InMemorySaver
```

Two module layouts are available: the flat one (`langgraph_rs.StateGraph`) and the LangGraph
one (`langgraph_rs.graph.StateGraph`, `langgraph_rs.checkpoint.memory.InMemorySaver`, …). The
second is what makes “rewrite only the import line” work.

### With maturin

```bash
pip install maturin
maturin develop --release --features "python python-async"
```

## Verifying the installation

```powershell
python -m unittest discover -s python\tests    # ~700 tests
python benchmarks\parity.py                    # diff against real LangGraph
python examples\quickstart\compare.py --check-only
```

## Troubleshooting

| Symptom | Cause |
|---|---|
| `import langgraph_rs` finds the `.so` but `langgraph_rs.graph` is missing | The package was not assembled: run `python python/build_package.py --release` instead of copying the shared library |
| Timings are 4–5× slower than the README | A debug build is in place; rebuild with `--release` |
| `cargo build` fails on `libsqlite3-sys` | Use `sqlite-bundled`, or install the system library and point `SQLITE3_LIB_DIR` at it |
| Two `langgraph` packages collide | `langgraph_rs` is deliberately **not** named `langgraph`, so both can be installed side by side |

## Next steps

- [Quickstart](quickstart.md) — Build a counter graph that loops until it reaches a target
- [Architecture](../architecture.md) — Module map, the super-step algorithm and the checkpoint model
- [Overview](../guides/graph-api/index.md) — Model a workflow as state, nodes and edges
