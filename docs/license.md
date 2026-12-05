# License

<p class="subtitle">MIT, plus the third-party dependency licences.</p>

MIT — see [LICENSE](https://github.com/myhMARS/langgraph-rs/blob/master/LICENSE) in the repository.

```
MIT License

Copyright (c) 2026 myhMARS

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

Redistributing the crate, the extension or the wheel carries three obligations, all of them from the
text above:

| Obligation | What it means in practice |
|---|---|
| Carry the notice | The copyright line and the permission notice travel with every copy or substantial portion of the software |
| No warranty | The software is provided as is, with no warranty of any kind |
| No liability | The authors and copyright holders are not liable for any claim, damage or other liability |

Nothing in the licence restricts commercial use, modification, sublicensing or redistribution; the
notice is the only condition.

## What this means for the LangGraph comparison

`langgraph_rs` re-implements behaviour observed in LangGraph (MIT licensed, © LangChain, Inc.) but
contains no LangGraph source. The `examples/` directory runs the real `langgraph` package next to
the port for comparison; that package is installed as a development dependency and is not vendored.

## Third-party dependencies

| Dependency | License |
|---|---|
| `pyo3` | Apache-2.0 / MIT |
| `serde`, `serde_json` | Apache-2.0 / MIT |
| `tokio` (with the `async` feature) | MIT |
| `rusqlite` (with `sqlite`) | MIT |
| `redis` (with `redis`) | BSD-3-Clause / MIT |
| `tokio-postgres` (with `postgres`) | MIT |

`cargo deny` is not wired up yet; `cargo tree` lists the full graph.

## Next steps

- [Overview](index.md) — A Rust implementation of the LangGraph runtime with Python bindings
