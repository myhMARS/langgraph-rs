# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-05

The first release: a Rust graph engine behind a Python module that mirrors LangGraph's public API.

### Added

- **LangGraph-compatible Python API** — `StateGraph`, `MessageGraph`, `CompiledStateGraph`,
  `Command`, `Send`, `interrupt`, the functional API (`entrypoint`, `task`), `ToolNode`,
  `create_react_agent`, `ValidationNode`, `RemoteGraph`, `InMemorySaver`, `SqliteSaver`,
  `InMemoryStore`, and the `langgraph.checkpoint.*` / `langgraph.store.*` layouts.
- **Streaming** — `values`, `updates`, `messages`, `custom`, `checkpoints`, `tasks`, `debug` and
  `tools` modes, subgraph namespaces, and the `v2` stream-part protocol.
- **Durability** — checkpointers for memory, SQLite (including LangGraph's own table layout) and
  the async SQLite saver; thread management, time travel from an earlier checkpoint, and
  `durability="sync" | "async" | "exit"`.
- **Persistence backends in every wheel** — SQLite is compiled into the extension (`sqlite-bundled`),
  Redis and Postgres clients are pure Rust, so `pip install` needs no system libraries.
- **Stable ABI wheels** — one `cp312-abi3` wheel per platform serves Python 3.12, 3.13 and 3.14:
  Linux x86_64 and aarch64 (manylinux), macOS x86_64 and arm64, Windows x64.
- **Parallelism and control** — `Send` fan-out, reducers, node retries and timeouts, per-run
  cooperative stop, error handlers, and the graph cache.

### Compatibility

Behaviour is checked against **LangGraph 1.2.25**: 102 parity scenarios in `benchmarks/parity.py`
compare both engines element by element, and the documentation runs 24 side-by-side pairs.
Known differences are listed on the [compatibility page](https://myhmars.github.io/langgraph-rs/compatibility/).

### Requirements

- **Python 3.12+**. The floor is the version where `typing.TypedDict` works with pydantic without
  a shim, so state schemas behave the way the documentation describes.
- **Rust 1.85+** only when building from source (the source distribution and a `git+https` install
  compile the extension locally); the wheels need no toolchain.

### Installing

```bash
# from the wheels attached to this release
uv add "langgraph-rs @ https://github.com/myhMARS/langgraph-rs/releases/download/v0.1.0/langgraph_rs-0.1.0-cp312-abi3-win_amd64.whl"

# from the repository, which builds the extension on this machine
uv add "langgraph-rs @ git+https://github.com/myhMARS/langgraph-rs@v0.1.0"
```

Publishing to PyPI is wired into the release workflow but stays off until the repository sets the
`PUBLISH_ENABLED` variable, so this release is distributed through GitHub.