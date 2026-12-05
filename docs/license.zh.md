# 许可

<p class="subtitle">MIT 许可，以及第三方依赖的许可。</p>

MIT —— 见仓库里的 [LICENSE](https://github.com/myhMARS/langgraph-rs/blob/master/LICENSE)。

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

分发 crate、扩展或 wheel 时有三项义务，全部来自上面的许可原文：

| 义务 | 实际含义 |
|---|---|
| 附带声明 | 版权行与许可声明需随每一份副本或软件的实质性部分一起分发 |
| 不提供担保 | 软件按「原样」提供，不附带任何形式的担保 |
| 不承担责任 | 作者与版权持有人不对任何索赔、损害或其他责任负责 |

许可不限制商业使用、修改、再许可或再分发；唯一的条件是保留上述声明。

## 与 LangGraph 对照意味着什么

`langgraph_rs` 重新实现了在 LangGraph（MIT 许可，© LangChain, Inc.）中观察到的行为，但不包含
LangGraph 的任何源码。`examples/` 目录会把真实的 `langgraph` 包与本实现并排运行用于对照；该包只作为
开发依赖安装，不随仓库分发。

## 第三方依赖

| 依赖 | 许可 |
|---|---|
| `pyo3` | Apache-2.0 / MIT |
| `serde`、`serde_json` | Apache-2.0 / MIT |
| `tokio`（启用 `async`） | MIT |
| `rusqlite`（启用 `sqlite`） | MIT |
| `redis`（启用 `redis`） | BSD-3-Clause / MIT |
| `tokio-postgres`（启用 `postgres`） | MIT |

目前还没有接入 `cargo deny`；完整依赖图请用 `cargo tree` 查看。

## 下一步

- [概览](index.md) — 用 Rust 实现的 LangGraph 运行时，附 Python 绑定
