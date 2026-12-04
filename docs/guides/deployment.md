# Deployment

<p class="subtitle">Building and distributing the native extension.</p>

The extension is a native module: deploying it means building the right target and shipping the
resulting package or wheel. There is no server component to deploy.

## What the build produces

One cargo invocation per feature set, then one assembly step; a wheel is the distribution form of the
same two artefacts.

```mermaid
flowchart LR
    features{"which features?"} --> memory["python only<br/>in-memory"]
    features --> backends["python, sqlite,<br/>redis, postgres"]
    memory --> build["cargo build --release"]
    backends --> build
    build --> ext["the compiled extension"]
    ext --> package["build_package.py<br/>target/python"]
    ext --> wheel["maturin build<br/>a wheel"]
    package --> tests["tests and the docs"]
    wheel --> deploy["pip install on the host"]
```

The feature set is a deployment decision: a persistent backend is only linked when its feature is on.

## Build the extension

The build is one cargo invocation plus one assembly step:

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
```

`build_package.py` copies the compiled module next to the Python sources in `target/python/langgraph_rs`,
which is the layout the tests and the docs use. Copying the `.so` alone is not enough: the shim modules
initialise the extension.

## Feature flags

| Feature | Adds |
|---|---|
| `python` | The PyO3 module (`import langgraph_rs`) |
| `python-async` | Async nodes and `AsyncStateGraph` |
| `sqlite` | `SqliteSaver` / `SqliteStore`; links the system SQLite |
| `sqlite-bundled` | The same, with SQLite compiled in — what the published wheels use |
| `redis` | `RedisSaver` / `RedisStore` |
| `postgres` | `PostgresSaver` / `PostgresStore` |
| `msgpack` | MessagePack serialisation for checkpoints |

Every feature is optional at the crate level; the Python package is built with all of them. A
persistent backend is only linked when its feature is enabled, so a deployment that only needs memory
compiles less.

## Static SQLite

A prebuilt SQLite keeps the wheel self-contained. The repository's own builds use a static library:

```powershell
$env:SQLITE3_STATIC = "1"
$env:SQLITE3_LIB_DIR = "$env:USERPROFILE\.cargo\sqlite3-lib"
cargo build --release --features "python sqlite"
```

Without `SQLITE3_STATIC` the linker needs a system SQLite at build time and a matching one at runtime.

## Wheels

`pyproject.toml` declares maturin as the build backend. The package is assembled from `python/`, and the
compiled module ships inside it as `langgraph_rs.langgraph_rs`:

```toml
[build-system]
requires = ["maturin>=1.7,<2.0"]
build-backend = "maturin"

[tool.maturin]
python-source = "python"
module-name = "langgraph_rs.langgraph_rs"
features = ["python", "python-async", "msgpack", "sqlite-bundled", "redis", "postgres", "abi3"]
```

`abi3` targets Python's stable ABI, so one wheel per platform serves every Python >= 3.12 instead of one
wheel per interpreter version. `maturin build --release` produces that wheel locally; a native module
is still platform-specific, so Linux, macOS and Windows each need their own build.
`.github/workflows/release.yml` builds the five published platforms on a `v*` tag, installs the wheel
and runs the Python suite, then publishes to TestPyPI and PyPI through trusted publishing. The
repository's own test runs build with `cargo build` and assemble the package with `build_package.py`.

## Checklist before shipping

- [ ] Built with `--release`; a debug build is several times slower.
- [ ] The features the deployment needs are enabled, and no others.
- [ ] The SQLite linkage matches the target (static for self-contained wheels).
- [ ] `python -c "import langgraph_rs"` works in a clean environment.
- [ ] The checkpointer backend is reachable from the deployed host ([Persistence](persistence/index.md)).
- [ ] The graph is compiled once at startup, not per request ([Run a local server](local-server.md)).

## Next steps

- [Observability](observability.md) — Stream modes, checkpoint history and per-node records in Rust
- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
