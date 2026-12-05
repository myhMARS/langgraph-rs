# Deployment

<p class="subtitle">Building and distributing the native extension.</p>

The extension is a native module: deploying it means choosing a feature set, building the matching target and
shipping the resulting wheel. There is no server component to deploy, and no runtime configuration file —
the graph and the checkpointer are values the application constructs.

## What a build produces

One Cargo invocation per feature set, one assembly step for local use, and maturin for a wheel. The same
source tree produces both.

<figure class="dg">
--8<-- "snippets/diagrams/deploy-build-matrix.svg"
<figcaption><strong>Figure 1.</strong> One Cargo feature set feeds maturin, which produces a stable-ABI wheel per platform plus a source distribution; a tag publishes both after the suite passes.</figcaption>
</figure>

The feature set is a deployment decision: a persistence backend is linked only when its feature is on, and the
published wheel turns every backend on so that a migrated LangGraph program finds the saver it imports.
`target/python` is the assembled tree the tests and the documentation import; the wheel is the same package
with the extension inside it.

## Build the extension

For local work the build is two commands: compile the extension, then copy the package next to it.

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
```

`build_package.py` copies the compiled module into `target/python/langgraph_rs` together with the Python
shims, which is the layout the tests and the docs load. Copying the `.so` or `.pyd` alone is not enough: the
shim package initialises the extension and imports it as `from . import langgraph_rs`.

For a wheel, maturin does the same assembly from `pyproject.toml`:

```powershell
maturin build --release --out dist
pip install dist/*.whl
```

## Feature flags

| Feature | What it gates |
|---|---|
| *(default)* | The graph engine, channels, checkpointing, interrupts, streaming, retries, stores and caches, with no Tokio and no database driver |
| `async` | The Tokio runtime adapter: `AsyncStateGraph`, `AsyncCompiledGraph`, async checkpointers and `async_task` |
| `python` | The PyO3 extension; it implies `async`, because the bindings carry an async twin of every graph |
| `python-async` | The PyO3 bridge that drives the async graph from `ainvoke` and `astream` |
| `sqlite` | `SqliteSaver`, `SqliteStore`, `SqliteCache`, and the LangGraph-layout reader and saver; links a system SQLite |
| `sqlite-bundled` | The same, with SQLite compiled into the extension; used by the published wheels |
| `redis` | `RedisSaver`, `RedisStore`, `RedisCache` |
| `postgres` | `PostgresSaver`, `PostgresStore`, `PostgresCache` |
| `msgpack` | MessagePack encoding for checkpoint interop |
| `abi3` | The stable ABI (`abi3-py312`), so one wheel serves every supported interpreter |

A persistent backend is only linked when its feature is enabled, so a memory-only deployment compiles less and
carries fewer system libraries. `python` is not an independent switch: it pulls in `async`.

## Wheels and the stable ABI

`pyproject.toml` declares maturin as the build backend, takes the Python source from `python/`, and ships the
extension as `langgraph_rs.langgraph_rs`. The feature list in that file is the published set:

```toml
[tool.maturin]
python-source = "python"
module-name = "langgraph_rs.langgraph_rs"
features = ["python", "python-async", "msgpack", "sqlite-bundled", "redis", "postgres", "abi3"]
```

`abi3` targets Python's stable ABI, so the wheel is `cp312-abi3` and serves every Python from 3.12 onwards
instead of one wheel per interpreter version. A native module is still platform-specific, so Linux, macOS and
Windows each need their own build. `requires-python = ">=3.12"` in the same file is the floor.

## Static SQLite and system libraries

The `sqlite` feature links `libsqlite3`, so a build host needs the development package — `libsqlite3-dev` in
the CI jobs. `sqlite-bundled` compiles the SQLite source into the extension and needs nothing at run time,
which is why the wheels use it.

When the system library is not available, a local static build works instead of the bundled feature:

```powershell
$env:SQLITE3_STATIC = "1"
$env:SQLITE3_LIB_DIR = "$env:USERPROFILE\.cargo\sqlite3-lib"
cargo build --release --features "python sqlite"
```

Redis and Postgres clients are pure Rust, so no client library is needed for those features. The database
itself is reached over the network at run time.

## What runs where

| Stage | Needs | Not needed |
|---|---|---|
| Build host | A Rust toolchain, maturin, and SQLite headers for the `sqlite` feature (not for `sqlite-bundled`) | A database server, a model, or any credentials |
| Installing host, from a wheel | `pip` and a matching platform | A Rust toolchain or a compiler |
| Installing host, from the sdist | A Rust toolchain, because the extension is compiled during the install | A prebuilt binary |
| Deployed host | The wheel and a reachable checkpointer backend | The source tree |

The `abi3` wheel is interpreter-independent from Python 3.12 upwards, so one build serves 3.12, 3.13 and 3.14
on the same platform. It is still platform-specific, which is why the source distribution exists as the fallback
for a platform without a wheel.

## The publish flow

| Stage | What runs |
|---|---|
| Every push and pull request | `fmt + clippy`, core tests, async tests, persistence tests, the Python binding suite, a wheel on Python 3.12 and 3.14, and a docs job |
| A `v*` tag | `python/check_versions.py` must agree with the tag, then the wheel matrix and the source distribution are built |
| After the build | The wheel is installed and the Python suite runs against it; the source distribution is installed the same way |
| Release | The wheels and the source distribution are attached to a GitHub Release |
| Publish | TestPyPI, then PyPI, only when the repository variable `PUBLISH_ENABLED` is `true` and the repository is the upstream one |

The macOS legs are marked optional: a retired runner image does not hold up a release that ships Linux and
Windows wheels plus the source distribution. Publishing is opt-in rather than automatic on a tag, so a tag
produces a GitHub Release first and a package-index upload only after the trusted publisher exists.

## Checklist before shipping

- [ ] Built with `--release`; a debug build is several times slower.
- [ ] The features the deployment needs are enabled, and no others.
- [ ] The SQLite linkage matches the target: `sqlite-bundled` for a self-contained wheel, `sqlite` plus a
      system library otherwise.
- [ ] The import works in a clean environment, and the backends the deployment names are present.
- [ ] The checkpointer backend is reachable from the deployed host ([Persistence](persistence/index.md)).
- [ ] The graph is compiled once at start-up, not per request ([Run a local server](local-server.md)).
- [ ] A thread created by the previous version still resumes ([Backward compatibility](backward-compatibility.md)).

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("inc", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"n": 0}))      # {'n': 1}
print([name for name in ("SqliteSaver", "RedisSaver", "PostgresSaver") if hasattr(lg, name)])
```

The second line is the feature check: a name missing from the list means the wheel was built without that
backend, and the fix is a different feature set rather than a different import.

## Next steps

- [Observability](observability.md) — Stream modes, checkpoint history and per-node records in Rust
- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
