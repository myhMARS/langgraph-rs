# `python/`

Scripts that build the bindings and check the repository. Run them from the repository root.

| Script | What it does | When it runs |
|---|---|---|
| [`build_package.py`](build_package.py) | Assembles the importable package into `target/python` | before any Python check |
| [`gen_stub.py`](gen_stub.py) | Writes the extension's type stub; `--check` fails when it is stale | type gate |
| [`check_types.py`](check_types.py) | Runs mypy twice: unannotated definitions, then the full check | type gate |
| [`check_versions.py`](check_versions.py) | Keeps `Cargo.toml` and `pyproject.toml` at one version, and checks a tag | release preflight |
| [`check_wheel_surface.py`](check_wheel_surface.py) | Imports every module of an installed package and resolves every `__all__` name | wheel job, release |
| [`check_docs_coverage.py`](check_docs_coverage.py) | Every LangGraph chapter maps to a page, or a recorded reason it does not | docs gate |
| [`check_docs_structure.py`](check_docs_structure.py) | Nav labels, translations, subtitles and footers stay consistent | docs gate |
| [`check_docs_links.py`](check_docs_links.py) | Every relative link resolves and every anchor names a heading | docs gate |
| [`release_notes.py`](release_notes.py) | Extracts one version's section from `CHANGELOG.md` for the release body | release |
| [`check_workflows.py`](check_workflows.py) | Parses each workflow like GitHub does, rejecting duplicate keys and empty jobs | CI gate |
| [`check_docs_diagrams.py`](check_docs_diagrams.py) | Renders every Mermaid block with `mermaid-cli` | docs gate (needs npx) |
| [`check_docs_snippets.py`](check_docs_snippets.py) | Runs every Python snippet in the pages | docs gate |
| [`check_docs_parity.py`](check_docs_parity.py) | Runs the comparison pairs and diffs their output | docs gate (needs langgraph) |
| [`check_docs_tone.py`](check_docs_tone.py) | Checks the English voice: formal, third person, no filler | docs gate |
| [`check_docs_tone_zh.py`](check_docs_tone_zh.py) | Checks the Chinese voice | docs gate |
| [`regen_doc_footers.py`](regen_doc_footers.py) | Rewrites the page footers after the nav changes | after a nav edit |

The checks are also the gates listed in [contributing](../docs/contributing/index.md). Each one
exits non-zero on failure and prints what is wrong, so they work in a pre-commit hook or a loop.

`python/tests` holds the Python test suite (`python -m unittest discover -s python/tests`, with
`PYTHONPATH` pointing at `target/python`).
