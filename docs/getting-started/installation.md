# Installation

<p class="subtitle">Requirements, the feature flags, and how the Python extension is assembled.</p>

Installation ends in one of two artefacts: the Rust library that a native program links, or the
Python package that `import langgraph_rs` resolves. The engine is identical in both cases. The
Python path adds an assembly step, because the bindings are a compiled extension plus a pure-Python
shim and the two have to sit in the same directory.

## From source to importable package

Both paths start from `src/`. The native path links the crate; the Python path compiles the same
crate into a shared library and wraps the shim around it.

<figure class="dg">
--8<-- "snippets/diagrams/install-build-pipeline.svg"
<figcaption><strong>Figure 1.</strong> <code>cargo build</code> turns <code>src/</code> into a compiled library; <code>build_package.py</code> copies the shim around that library, and the resulting directory is what <code>PYTHONPATH</code> points at.</figcaption>
</figure>

The upper row is the compiled artefact: `src/` through `cargo build --release` into
`target/release`, where a `cdylib` (`langgraph_rs.dll` on Windows, `liblanggraph_rs.so` elsewhere,
as `build_package.py` names them) lives next to the `rlib` used for native linking. The lower row is
the Python route: the shim in `python/langgraph_rs`, the assembler, and the finished package in
`target/python/langgraph_rs`. The assembler copies the shim and drops the compiled library inside it
as `langgraph_rs.pyd` (`.so` on other platforms), so a single directory serves both imports.

The shim is not optional. `import langgraph_rs` resolves the *package*, and its `__init__.py` loads
the compiled module from inside that package (`from . import langgraph_rs`). A bare shared library
on `PYTHONPATH` fails to import with a message that names the missing extension and suggests
rebuilding the package.

## Requirements

| Requirement | Version | Why it is needed |
|---|---|---|
| Rust | 1.85 or newer | `Cargo.toml` sets `edition = "2024"` and `rust-version = "1.85"` |
| Python | 3.12 or newer | `pyproject.toml` declares `requires-python = ">=3.12"`; the extension is a PyO3 0.29 `cdylib` |
| `langchain-core` | 0.3.11 or newer | the shim implements LangGraph's API over `BaseMessage`, `RunnableConfig` and the callback types |
| C toolchain | any | MSVC on Windows, `build-essential` on Linux, the Xcode command-line tools on macOS |
| SQLite / Redis / Postgres | optional | only the enabled backend feature loads the matching driver |

`langchain-core` is a runtime dependency of the Python package, not of the engine. Without it the
import raises an `ImportError` that names the missing distribution, because the shim cannot build
its compatibility classes.

## The feature matrix

A Cargo feature is a compile-time switch: it compiles extra modules and, for the database features,
adds a driver dependency. The crate has **no default feature**, so a plain dependency already
contains the whole synchronous engine — `StateGraph`, the channel set, `InMemorySaver`, node
interrupts, streaming, retries, the store and the node cache — without Tokio and without a database
client.

<figure class="dg">
--8<-- "snippets/diagrams/install-feature-gates.svg"
<figcaption><strong>Figure 2.</strong> The three Python features form a chain — <code>python-async</code> needs <code>python</code>, which needs <code>async</code> — while every backend feature is opted into on its own.</figcaption>
</figure>

| Feature | Pulls in | What it adds |
|---|---|---|
| *(default)* | nothing | the synchronous engine: `StateGraph`, `CompiledGraph`, channels, checkpointing, interrupts, streaming, `InMemorySaver` / `InMemoryStore` / `InMemoryCache` |
| `async` | `tokio`, `futures` | `tokio_runtime`: `AsyncStateGraph`, `AsyncCompiledGraph`, `AsyncContext`, `async_task`, `async_entrypoint`, `AsyncCheckpointer`, `BlockingSaver` |
| `python` | `pyo3` and **`async`** | `adapters::python`, the PyO3 extension module |
| `python-async` | `python` and `pyo3-async-runtimes` | the bridge that drives the async twin of a graph from `ainvoke` / `astream` |
| `sqlite` | `rusqlite` | `SqliteSaver`, `SqliteStore`, `SqliteCache`, `LangGraphSqliteSaver`, `LangGraphSqliteReader`; links the system SQLite |
| `sqlite-bundled` | `sqlite` and `rusqlite/bundled` | the same types with SQLite compiled in, so no system library is required |
| `redis` | `redis` | `RedisSaver`, `RedisStore`, `RedisCache`; `AsyncRedisSaver` additionally needs `async` |
| `postgres` | `postgres`, `tokio-postgres` | `PostgresSaver`, `PostgresStore`, `PostgresCache`; `AsyncPostgresSaver` additionally needs `async` |
| `msgpack` | the crate's own codec | `interop::checkpoint_to_langgraph_msgpack` and `interop::checkpoint_from_langgraph_msgpack` |
| `abi3` | `python` and `pyo3/abi3-py312` | one stable-ABI wheel per platform instead of one wheel per interpreter version |

Two consequences deserve a paragraph of their own.

**`python` implies `async`.** The bindings carry an async twin of every compiled graph, so the Tokio
runtime is part of the `python` feature instead of an independent switch. `Cargo.toml` spells it
out as `python = ["dep:pyo3", "async"]`, and no supported build enables the bindings without the
runtime.

**`python-async` is about the bridge, not the engine.** A build with `python` and without
`python-async` still imports, still compiles synchronous graphs and still runs them. Only the async
entry point is missing: constructing `AsyncStateGraph` raises a `RuntimeError` saying that the build
has no `python-async` feature and that the async API is unavailable, and it names the rebuild
command. The wheel that maturin builds sets the full feature list from `[tool.maturin]` in
`pyproject.toml`.

## Install for Rust

A native program depends on the crate and on `serde`, because `State` requires `Serialize` and
`Deserialize`:

```toml
[dependencies]
langgraph-rs = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

`serde_json` supplies `Value` and the `json!` macro for graphs whose channels are untyped. To enable
optional capabilities, list them on the same line:

```toml
[dependencies]
langgraph-rs = { version = "0.3", features = ["async", "sqlite", "msgpack"] }
```

The repository's own examples are the runnable reference for the whole API surface. Each one is a
declared `[[example]]` target and is kept compilable:

```bash
cargo run --example docs_quickstart      # examples/quickstart/docs_snippet.rs
cargo run --example quickstart_native    # examples/quickstart/native_demo.rs
```

## Install for Python

The Python package is assembled in four steps. The commands below assume the repository root as the
working directory.

1. **Build the extension.** `python` pulls in `async` automatically, so the only additions named
   here are the backends and the checkpoint codec:

   ```powershell
   cargo build --release --features "python python-async sqlite redis postgres msgpack"
   ```

2. **Assemble the package.** The script copies the shim and the compiled library, then prints the
   directory to import from:

   ```powershell
   python python/build_package.py --release
   # assembled <repo>\target\python\langgraph_rs from <repo>\target\release\langgraph_rs.dll
   # run with: PYTHONPATH=<repo>\target\python;$PYTHONPATH
   ```

3. **Point `PYTHONPATH` at the package.** One process only, or set it in the shell profile:

   ```powershell
   $env:PYTHONPATH = "<repo>\target\python"
   ```

4. **Import and run a graph.** Both module layouts resolve, and the flat names are the same objects:

   ```python
   import langgraph_rs as lg
   from langgraph_rs.checkpoint.memory import InMemorySaver
   from langgraph_rs.graph import END, START, StateGraph

   print(lg.__name__)                        # langgraph_rs
   print(StateGraph is lg.StateGraph)        # True

   graph = StateGraph({"value": "last_value"})
   graph.add_node("inc", lambda state: {"value": state["value"] + 1})
   graph.add_edge(START, "inc")
   graph.add_edge("inc", END)

   app = graph.compile(checkpointer=InMemorySaver())
   print(app.invoke({"value": 0}, {"configurable": {"thread_id": "install"}}))   # {'value': 1}
   ```

Two module layouts are available: the flat one (`langgraph_rs.StateGraph`) and the LangGraph one
(`langgraph_rs.graph.StateGraph`, `langgraph_rs.checkpoint.memory.InMemorySaver`, …). The second is
what makes an import-line-only migration from `langgraph` possible; both are re-exports of the same
objects, which is why the identity check above holds.

`pyproject.toml` also makes an ordinary install possible: it declares `build-backend = "maturin"`,
`python-source = "python"` and `module-name = "langgraph_rs.langgraph_rs"`, plus the feature list
under `[tool.maturin]`, so `pip install .` produces the same shim-plus-extension layout.

## Build in release mode

The assembler accepts `--release`, and the flag is not a preference. Its own help text puts the cost
at 4–5×: in a debug build the engine runs 4–5× slower, so timings, benchmarks and latency-sensitive
tests measure the build profile instead of the engine. Release mode is therefore the profile in
every documented command above, including the one that produces `target/python` for the snippet
checker.

`--inplace` answers a related failure. Without it, the extension exists only inside
`target/python/langgraph_rs`, so `PYTHONPATH=<repo>/python` — a leftover environment variable, or
an IDE that puts `python/` on `sys.path` — imports the shim from the source tree and finds no
extension next to it.

<figure class="dg">
--8<-- "snippets/diagrams/install-package-layout.svg"
<figcaption><strong>Figure 3.</strong> The assembled package holds the shim and the compiled module side by side, while the bare source tree holds the shim alone — the difference between a working import and an <code>ImportError</code>.</figcaption>
</figure>

The left panel is the outcome of step 2: `__init__.py`, the sub-packages that carry the LangGraph
layout, and `langgraph_rs.pyd` in one directory. The right panel is the source tree, which is
useful for editing the shim and useless for importing until `--inplace` copies the extension into
it. `*.pyd` and `*.so` files are git-ignored, so the copied extension never reaches a commit.

## Verify the installation

Four checks, from cheapest to most thorough. Each one assumes `PYTHONPATH` is set as above.

| Check | Command | What it proves |
|---|---|---|
| Import | `python -c "import langgraph_rs; from langgraph_rs.graph import StateGraph; print('import ok')"` | the package, the shim and the extension all resolve |
| Graph | the step 4 program under [Install for Python](#install-for-python) | a graph compiles, runs and persists on a thread |
| Bindings | `python -m unittest discover -s python\tests` | the 37 binding test modules pass against the assembled package |
| Parity | `python examples\quickstart\compare.py --check-only` | the quickstart prints the same state as Python LangGraph and as the native example |

`python benchmarks\parity.py` is the deeper comparison: it builds each scenario on both engines,
diffs the observable behaviour and writes `benchmarks/parity_results.json` alongside
`benchmarks/PARITY.md`. It needs LangGraph itself installed, because the comparison is against the
reference implementation rather than against a recorded expectation.

## Which features to enable

| Situation | Enable | Note |
|---|---|---|
| A synchronous service, CLI or library | nothing | `default = []`; Tokio is not linked |
| Async nodes or `await` on I/O | `async` | `AsyncStateGraph` and the async savers |
| Checkpoints that outlive the process, on one machine | `sqlite` or `sqlite-bundled` | `sqlite-bundled` when no system SQLite is available |
| Several processes behind a network | `redis` or `postgres` | both ship sync and async savers |
| Checkpoints that LangGraph must read byte for byte | `msgpack` | `interop::checkpoint_to_langgraph_msgpack` |
| Python callers | `python` and `python-async` | the second is required for `ainvoke` / `astream` |
| A distributable wheel | `abi3` | one wheel per platform across supported interpreters |

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `langgraph_rs.graph` is missing although the `.so` imports | the library was copied without the shim | run `python python/build_package.py --release` instead of copying the library |
| `ImportError: the compiled extension is not inside this package` | `PYTHONPATH` points at `python/`, the source tree | point it at `target/python`, or reassemble with `--inplace` |
| Timings are 4–5× slower than the README | a debug build is on `PYTHONPATH` | rebuild with `--release` |
| `RuntimeError: ... no python-async feature` | the extension was built with `python` only | rebuild with `python-async` |
| `libsqlite3-sys` fails to build | no system SQLite for the `sqlite` feature | switch to `sqlite-bundled`, or point `SQLITE3_LIB_DIR` at the library |
| Two `langgraph` packages collide | both distributions installed | none needed: `langgraph_rs` is deliberately not named `langgraph`, so both coexist |

## Next steps

- [Quickstart](quickstart.md) — Build a counter graph that loops until it reaches a target
- [Architecture](../architecture.md) — Module map, the super-step algorithm and the checkpoint model
- [Overview](../guides/graph-api/index.md) — Model a workflow as state, nodes and edges
