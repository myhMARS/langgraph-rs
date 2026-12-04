# Contributing

<p class="subtitle">Build, test, layout and what a change needs.</p>

Small, focused pull requests with a test are the easiest to review. This page covers what "done"
means for a change.

## Set up

```powershell
git clone https://github.com/myhMARS/langgraph-rs
cd langgraph-rs
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
$env:PYTHONPATH = "$PWD\target\python"
```

Requirements: Rust 1.85+ (edition 2024), Python 3.12+ for the bindings, a C toolchain.

## The four gates

Every gate runs locally and in CI; a change is ready when all of them pass.

```mermaid
flowchart LR
    change["a change"] --> fmt["cargo fmt<br/>cargo clippy"]
    fmt --> rust["cargo test<br/>the engine"]
    rust --> python["python -m unittest<br/>the bindings"]
    python --> types["check_types<br/>gen_stub --check"]
    types --> docs["docs gates<br/>mkdocs --strict"]
    docs --> merge["ready to merge"]
    fmt -.->|fail| fix["fix and re-run"]
    python -.->|fail| fix
    docs -.->|fail| fix
```

## The four gates

Every change must pass all four; CI runs the same commands.

| Gate | Command | Notes |
|---|---|---|
| Rust tests | `cargo test --all-targets --features "async msgpack sqlite"` | no database needed |
| Python tests | `$env:PYTHONPATH = "target\python"; python -m unittest discover -s python\tests` | ~710 tests |
| Lints | `cargo fmt --all --check` and `cargo clippy --all-targets --all-features -- -D warnings` | warnings are errors in CI |
| Types | `python python/check_types.py`, `python python/gen_stub.py --check` | the stub shipped next to the extension matches its signatures |
| Docs | `python python/check_docs_coverage.py`, `python python/check_docs_structure.py`, `python python/check_docs_links.py`, `python python/check_docs_diagrams.py`, `python python/check_docs_snippets.py`, `python python/check_docs_parity.py` + `mkdocs build --strict`; `python python/check_versions.py` keeps the crate and package versions equal; `python python/check_wheel_surface.py` audits the assembled package and the installed wheel | every snippet runs; every LangGraph chapter maps to a page; nav labels, translations and subtitles stay consistent |

Database-backed tests (`sqlite`, `redis`, `postgres`) are opt-in through environment variables:
`REDIS_URL`, `POSTGRES_URL`, or a `langgraph_sqlite` path fixture.

## Layout

```
src/                engine (kernel + adapters, hexagonal layout)
  _internal/        ports, state schema, errors, channels
  graph/            builder, compiled graph, options
  pregel/           the superstep loop
  adapters/         memory, sqlite, redis, postgres, tokio, python
python/langgraph_rs Python package (the LangGraph-shaped API)
python/tests/       the Python suite
docs/               the documentation site (this site)
examples/           one directory per feature: LangGraph / binding / native + compare.py
tests/              Rust integration tests
benchmarks/         parity scenarios and measurements
```

## What a change needs

1. **A test that fails before it.** For behaviour taken from LangGraph, add a parity scenario in
   `benchmarks/parity.py` rather than a hand-written expectation.
2. **No reverse calls into Python.** The engine never imports `langgraph_rs`; the Python layer is a
   binding, not a dependency. `grep -rn "langgraph_rs" src/` must stay clean apart from comments.
3. **Docs follow the code.** Every page or snippet added is executed by
   `python/check_docs_snippets.py` in CI; a paragraph that describes behaviour the code does not have
   is a bug.
4. **Keep the compatibility page honest.** If a behaviour diverges from LangGraph 1.2.25, add a row
   to [Compatibility](../compatibility.md) with both sides' behaviour.

## Commit messages

`area: imperative summary` — for example `fix(redis): list threads on the async saver`. The body
explains *why* and names the measurement or test that proves it.

## Reporting a difference from LangGraph

Include: the LangGraph version, a minimal script that shows both behaviours, and the observed vs
expected output. If it is a crash, the Rust backtrace or the Python traceback is enough.

The scripts behind these gates, with what each one protects, are listed in
[`python/README.md`](https://github.com/myhMARS/langgraph-rs/blob/master/python/README.md).

## Cutting a release

A release is a tag. `.github/workflows/release.yml` runs these jobs in order:

1. **version** — `check_versions.py` confirms the tag matches `Cargo.toml` and `pyproject.toml`.
2. **wheel** — five platforms are built with the wheel feature set (`sqlite-bundled`, `redis`,
   `postgres`, `abi3`), one wheel per platform.
3. **sdist** — the source distribution.
4. **test-wheel / sdist** — each artefact is installed on a clean runner and the Python suite plus
   `check_wheel_surface.py` run against it, so a broken wheel or sdist never reaches the index.
5. **GitHub Release** — the wheels and the sdist are attached to the release, so a tag alone gives
   installable artifacts.
6. **TestPyPI, then PyPI** — only when the repository variable `PUBLISH_ENABLED` is `true`; the PyPI
   job also needs a `v*` tag, so a manual `workflow_dispatch` can exercise TestPyPI on its own.

```bash
# 1. bump the version in Cargo.toml and pyproject.toml (they must match)
# 2. land it on master, then tag
git tag v0.1.0 && git push origin v0.1.0
```

Without an index, install straight from the repository — this builds the extension, so the machine
needs Rust 1.85+:

```bash
uv add "langgraph-rs @ git+https://github.com/myhMARS/langgraph-rs@v0.1.0"
```

Publishing to PyPI is opt-in. The workflow uses trusted publishing, so turning it on means a `pypi`
and a `testpypi` environment with this workflow registered as a trusted publisher, plus the
`PUBLISH_ENABLED` repository variable — no API token lives in the repository.

### If a publish fails

PyPI does not accept a second upload of the same version, so the recovery differs by failure point:

- **Before the upload** — fix the code, delete the old tag, and tag the same version again; nothing has
  been published yet.
- **Partway through the files** — re-run the failed job. Both publish steps pass `skip-existing: true`,
  so the files that already landed are skipped instead of failing the run.
- **After the upload** — the version is spent. Bump the patch version, tag again, and publish that;
  deleting a released version on PyPI is possible but rarely worth it.

## License

Contributions are accepted under the [MIT license](../license.md).

## Diagrams

Pages carry Mermaid diagrams: they are text, so they translate with the page and review in a diff. The
fence is a plain `mermaid` block; `mkdocs.yml` maps it through `pymdownx.superfences`.

Three rules come from the parser, and each one costs a render if broken:

- `graph`, `end`, `call`, `class`, `style`, `default` are reserved: never use them as a node id.
- A comma inside an edge label splits the label; write `yes attempts left`, not `yes, attempts left`.
- A `subgraph` title cannot contain parentheses.

`python python/check_docs_diagrams.py` renders every block with `mermaid-cli`, so a broken diagram fails
before it reaches the site. The browser loads Mermaid 11 from the theme, which supports the same
diagram types (`flowchart`, `sequenceDiagram`, `xychart-beta`).

## Documentation voice

The site follows the register of LangGraph's own documentation, and `python/check_docs_tone.py`
enforces the mechanical part of it:

- Declarative sentences and imperative instructions. No second-person address, no first-person
  narration, no contractions.
- No conversational filler: intensifiers, hedges and discourse markers that add no information.
- No rhetorical questions in body text; the FAQ is the one page whose headings are questions.
- Headings name the subject ("Define and update state"), not the reader's action.
- Claims about behaviour carry a snippet that CI executes, or a measurement recorded next to them.

## Next steps

- [FAQ](../faq.md) — Short answers to the questions that keep coming up
- [License](../license.md) — MIT, plus the third-party dependency licences
