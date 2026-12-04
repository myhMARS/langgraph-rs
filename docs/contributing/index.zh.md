# 参与贡献

<p class="subtitle">构建、测试、代码布局与一次改动的要求。</p>

小而聚焦、带测试的 pull request 最容易评审。本页说明"改完了"意味着什么。

## 准备环境

```powershell
git clone https://github.com/myhMARS/langgraph-rs
cd langgraph-rs
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
$env:PYTHONPATH = "$PWD\target\python"
```

环境要求：Rust 1.85+（edition 2024），Python 绑定需要 3.9+，以及 C 工具链。

## 四道闸门

任何改动都必须通过这四项；CI 跑的是同样的命令。

| 闸门 | 命令 | 说明 |
|---|---|---|
| Rust 测试 | `cargo test --all-targets --features "async msgpack sqlite"` | 不需要数据库 |
| Python 测试 | `$env:PYTHONPATH = "target\python"; python -m unittest discover -s python\tests` | 约 710 个 |
| 静态检查 | `cargo fmt --all --check` 与 `cargo clippy --all-targets --all-features -- -D warnings` | CI 里警告即错误 |
| 类型 | `python python/check_types.py`、`python python/gen_stub.py --check` | 随扩展发布的 stub 与其签名一致 |
| 文档 | `python python/check_docs_coverage.py`、`python python/check_docs_structure.py`、`python python/check_docs_snippets.py`、`python python/check_docs_parity.py` + `mkdocs build --strict` | 每个片段都执行；每个 LangGraph 章节都映射到页面；导航标签、译文与副标题保持一致 |

需要数据库的测试（`sqlite`、`redis`、`postgres`）通过环境变量按需启用：`REDIS_URL`、
`POSTGRES_URL`，或一个 `langgraph_sqlite` 路径夹具。

## 代码布局

```
src/                引擎（内核 + 适配器，六边形布局）
  _internal/        端口、状态 schema、错误、通道
  graph/            构建器、编译后的图、选项
  pregel/           superstep 循环
  adapters/         memory、sqlite、redis、postgres、tokio、python
python/langgraph_rs Python 包（LangGraph 形状的 API）
python/tests/       Python 测试套件
docs/               文档站（就是本站）
examples/           每个功能一个目录：LangGraph / 绑定 / 原生 + compare.py
tests/              Rust 集成测试
benchmarks/         parity 场景与测量
```

## 一次改动需要什么

1. **先有一个会失败的测试。** 对来自 LangGraph 的行为，优先在 `benchmarks/parity.py` 加一个对照
   场景，而不是手写期望值。
2. **不许出现反向调用 Python。** 引擎从不 import `langgraph_rs`；Python 层是绑定，不是依赖。
   `grep -rn "langgraph_rs" src/` 除注释外必须干净。
3. **文档跟着代码走。** 新增页面或片段会被 `python/check_docs_snippets.py` 在 CI 里执行；
   "描述了一个代码里没有的行为"和 bug 同等对待。
4. **保持兼容页诚实。** 如果行为与 LangGraph 1.2.25 不同，在[兼容性](../compatibility.md)里加一行，
   写清两侧各自的行为。

## 提交信息

`area: 祈使句摘要` —— 例如 `fix(redis): list threads on the async saver`。正文解释**为什么**，
并给出证明它的测量或测试。

## 报告与 LangGraph 的差异

请附上：LangGraph 版本、能同时展示两侧行为的最小脚本、实际输出与期望输出。若是崩溃，Rust
backtrace 或 Python traceback 即可。

## 许可

贡献按 [MIT 许可](../license.md) 接受。

## 文档语气

本站沿用 LangGraph 官方文档的语气，其中可机械检查的部分由 `python/check_docs_tone.py` 把关：

- 陈述句与祈使句。不使用第二人称、第一人称与缩写形式。
- 不使用口语填充词（"just"、"simply"、"actually"、"really"、"of course"）。
- 正文不用反问句；只有 FAQ 的标题是问题形式。中文侧同样不使用第二人称，不用语气词与口语填充词，
  由 `python/check_docs_tone_zh.py` 检查。
- 标题陈述主题（"定义与更新状态"），而不是读者的动作。
- 关于行为的断言，要么配有 CI 会执行的片段，要么在旁边记录实测数据。

## 下一步

- [常见问题](../faq.md) — 常见问题的简短回答
- [许可](../license.md) — MIT 许可，以及第三方依赖的许可
