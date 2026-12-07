# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-07

A streaming and state-fidelity release: the live stream now covers every mode LangGraph streams,
generator nodes are accepted, and values JSON cannot carry survive a restart.

### Added

- **Generator nodes** — `def node(state): yield …` and `async def node(state): yield …` are accepted
  by both builders. Yields are folded the way LangGraph's `RunnableLambda` folds them: a chunk that
  supports `+` accumulates, anything else replaces, so a node that yields mappings ends with its
  last mapping as the output and a `return` after the yields is ignored.
- **Tagged value encoding** — sets, bytes, datetimes, UUIDs, enum members and dataclass instances are
  stored as `{"__langgraph_rs_type__": kind, …}` instead of a process-local reference, so they come
  back with their type after a restart or on another worker. A class defined inside a function has no
  import path and keeps the reference; so does any other object.
- **`AsyncStateGraph` schema layers** — `input_schema`, `output_schema`, `private_schema` and
  `managed_values` are applied by the async builder, as they already were by the sync one. They had
  been accepted and silently dropped.

### Changed

- **Live streaming covers one-element mode lists** — `stream_mode=["updates"]` now delivers each
  superstep as it finishes, with the `(mode, payload)` wrapper, instead of collecting the run.
- **Live streaming covers `Command` input** — a resume streams its chunks as they are produced, and
  `stream(None, config)` continues a thread the same way.
- **Live streaming covers `debug`, `tasks` and `checkpoints`** — those modes were assumed to need
  bookkeeping the live path lacked; the engine already emits the same chunks, so they stream too.
- **The async builder streams while a node runs** — a Python node call is wrapped in
  `block_in_place`, so the worker hands its queued tasks on instead of parking them for the node's
  duration. Chunks from an earlier superstep reach the consumer immediately for both coroutine and
  blocking sync nodes.

### Fixed

- **Resume lifecycle event** — a `stream(Command(resume=…))` run recorded no `resume` event, so a
  callback handler saw the original interrupt as the last event.
- **Reducer seeds** — `empty_like` no longer manufactures `{}` (or `[]`) for a value it cannot
  describe, which fed a reducer two different types.

### Compatibility

- The Python suite is **906 tests**; `benchmarks/parity.py` is **102/102 equivalent** against
  LangGraph 1.2.25.
- Chunk arrival for a two-node graph with 0.3 s nodes now matches LangGraph across `stream`,
  `astream` with coroutine nodes and `astream` with blocking nodes: 0.31 s / 0.61 s.
- The verified differences are on the [compatibility page](https://myhmars.github.io/langgraph-rs/compatibility/);
  the pages that described the old streaming limits were corrected.

## [0.3.0] - 2026-12-06

A compatibility release focused on checkpoint serialization, storage extension points and join
scheduling.

### Added

- **Checkpoint serializer port** — `CheckpointSerializer` / `SerializedCheckpoint`, and
  `serde=` on `InMemorySaver`, `SqliteSaver`, `PostgresSaver` and `RedisSaver`. Native savers keep
  their legacy JSON/msgpack encoding for existing threads and store custom encodings alongside it.
- **Pluggable in-memory storage** — `CheckpointStorage` / `CheckpointStorageFactory`,
  `InMemorySaver::with_storage_factory`, and Python `InMemorySaver(factory=...)` with custom
  `defaultdict`-style containers.
- **`checkpoint.serde.event_hooks`** — listener registration/removal and blocked/allowed serializer
  events, including listener isolation.
- **`NamedBarrierValueAfterFinish`** — full `seen` / `finished` state, terminal-step `finish()`,
  checkpoint restore, and `join:<sources>:<target>` task triggers.
- **Real join barriers for multi-source static edges** — `add_edge([sources], target)` now creates a
  persisted join channel and schedules the target once, even when the sources finish in different
  supersteps; sync and async builders share the behavior.
- **Documentation chapters** — Subgraphs and Parallelism are top-level sections, with a dedicated
  parallelism guide covering supersteps, joins, `Send` and task triggers.

### Fixed

- Unfinished barrier state no longer leaks into node input or `stream_mode="tasks"` task input.
- Multi-source targets no longer run once per source superstep.

### Compatibility

- The independent audit in `audit/` covers **231/231 equivalent scenarios** against LangGraph
  1.2.25, with 0 known differences and 0 failures.
- Python suite: **866 tests passing**; `benchmarks/parity.py`: **102/102**.
- Remaining, deliberately documented differences (cancellation timing, abandoned streams,
  `InMemoryCache` entry shape, `trace_policy`, and the extension-only builders/options) are listed
  on the [compatibility page](https://myhmars.github.io/langgraph-rs/compatibility/).

## [0.2.0] - 2026-12-05

A compatibility-focused release: the independent differential audit now matches LangGraph 1.2.25
on every one of its 224 scenarios.

### Added

- **`NamedBarrierValue` channels** — the Python channel protocol is implemented, mapped onto the
  engine barrier, and a completed barrier reads as `None` (results and snapshots) like LangGraph.
- **`ToolNode(store=...)`** — a node-level store now overrides the run store for `InjectedStore`
  tools while the node executes.
- **Store identity** — the object passed to `compile(store=...)` is returned unchanged by
  `app.store`, `runtime.store`, `get_store()` and injected `store` parameters.
- **`DeltaChannel` counters** — `counters_since_delta_snapshot` metadata, including snapshot
  cadence, now matches LangGraph.
- **Builder and compiled-graph introspection** — `StateGraph.nodes` / `edges` / `branches` /
  `channels` / `schemas` / `waiting_edges` / `compiled`, compiled `nodes` as `PregelNode` objects,
  and `channels` including `__start__`, `__pregel_tasks` and `branch:to:<node>`.

### Fixed

- `stream_mode="messages"` now forwards messages written by nodes, with LangGraph's full metadata,
  including nested subgraph namespaces and async streams.
- Nested (2+ level) `get_state(subgraphs=True)`, `update_state`, `bulk_update_state`, `task_id`
  and `checkpoint_id` handling; `checkpoint_map` includes every ancestor namespace.
- `ToolNode` invalid-argument messages now use LangGraph's filtered `ToolInvocationError` text.
- `inspect.signature` for `invoke` / `ainvoke` / `stream` / `astream` lists LangGraph's keywords.
- `Interrupt` exposes LangGraph's dataclass shape (`is_dataclass`, `fields`, `asdict`).
- A closed `SqliteSaver` now raises `sqlite3.ProgrammingError` with the same message as LangGraph.
- `DeltaChannel` snapshot counters, named-barrier consumption, tool payload ids, subgraph checkpoint
  parents and other state/history details were aligned with the reference implementation.

### Compatibility

- The independent audit in `audit/` covers 225 scenarios across 11 modules; **225/225 are
  equivalent to LangGraph 1.2.25, 0 known differences, 0 failures**.
- Python suite: **842 tests passing**; `benchmarks/parity.py`: **102/102**.
- Remaining, deliberately documented differences (cancellation timing, scalar `Send` args,
  functional stream shapes, extension-only builders/options, partial `InMemoryCache` protocol,
  custom savers/serializers, `attach_*`, DeltaChannel internal storage) are listed on the
  [compatibility page](https://myhmars.github.io/langgraph-rs/compatibility/).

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