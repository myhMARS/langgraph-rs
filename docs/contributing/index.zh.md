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

环境要求：Rust 1.85+（edition 2024），Python 绑定需要 3.12+，以及 C 工具链。

## 四道闸门

每道闸门本地与 CI 都会跑；全部通过才算一次改动完成。

```mermaid
flowchart LR
    change["一次改动"] --> fmt["cargo fmt<br/>cargo clippy"]
    fmt --> rust["cargo test<br/>引擎"]
    rust --> python["python -m unittest<br/>绑定"]
    python --> types["check_types<br/>gen_stub --check"]
    types --> docs["文档闸门<br/>mkdocs --strict"]
    docs --> merge["可以合并"]
    fmt -.->|失败| fix["修好后重跑"]
    python -.->|失败| fix
    docs -.->|失败| fix
```

## 四道闸门

任何改动都必须通过这四项；CI 跑的是同样的命令。

| 闸门 | 命令 | 说明 |
|---|---|---|
| Rust 测试 | `cargo test --all-targets --features "async msgpack sqlite"` | 不需要数据库 |
| Python 测试 | `$env:PYTHONPATH = "target\python"; python -m unittest discover -s python\tests` | 约 710 个 |
| 静态检查 | `cargo fmt --all --check` 与 `cargo clippy --all-targets --all-features -- -D warnings` | CI 里警告即错误 |
| 类型 | `python python/check_types.py`、`python python/gen_stub.py --check` | 随扩展发布的 stub 与其签名一致 |
| 文档 | `python python/check_docs_coverage.py`、`python python/check_docs_structure.py`、`python python/check_docs_links.py`、`python python/check_versions.py`、`python python/check_wheel_surface.py`（装配后的包与装好的 wheel 都审）、`python python/check_docs_diagrams.py`、`python python/check_docs_snippets.py`、`python python/check_docs_parity.py` + `mkdocs build --strict` | 每个片段都执行；每个 LangGraph 章节都映射到页面；导航标签、译文与副标题保持一致 |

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

这些闸门背后的脚本、以及每个脚本守住什么，列在
[`python/README.md`](https://github.com/myhMARS/langgraph-rs/blob/master/python/README.md) 里。

## 发布一次版本

一次发布就是一个 tag。`.github/workflows/release.yml` 按顺序执行这些任务：

1. **version** —— `check_versions.py` 确认 tag 与 `Cargo.toml`、`pyproject.toml` 一致
2. **wheel** —— 用 wheel 的 feature 组合（`sqlite-bundled`、`redis`、`postgres`、`abi3`）构建五个平台，
   每个平台一个 wheel
3. **sdist** —— 源码分发包
4. **test-wheel / sdist** —— 两个产物各自在干净 runner 上安装，并跑 Python 测试与
   `check_wheel_surface.py`，坏掉的 wheel 或 sdist 不会进索引
5. **GitHub Release** —— wheel 与 sdist 作为附件挂到 Release 上，因此只打 tag 也能拿到可安装的产物
6. **TestPyPI，然后 PyPI** —— 仅当仓库变量 `PUBLISH_ENABLED` 为 `true` 时运行；PyPI 任务还要求 `v*` tag，
   因此手动 `workflow_dispatch` 可以单独演练 TestPyPI

```bash
# 1. 在 Cargo.toml 与 pyproject.toml 里同步改版本号（两者必须一致）
# 2. 合入 master 后打 tag
git tag v0.1.0 && git push origin v0.1.0
```

没有包索引时，直接从仓库安装——这会现场编译扩展，因此机器需要 Rust 1.85+：

```bash
uv add "langgraph-rs @ git+https://github.com/myhMARS/langgraph-rs@v0.1.0"
```

发布到 PyPI 是可选动作。工作流走 trusted publishing，因此开启它需要 `pypi` 与 `testpypi` 两个 environment、
把本工作流注册为可信发布者，并设置 `PUBLISH_ENABLED` 仓库变量——仓库中不保存任何 token。


### 发布失败了怎么办

PyPI 不接受同一版本的第二次上传，因此按失败发生的位置处理：

- **上传之前** —— 修好代码、删除旧 tag，再为同一版本重新打 tag；此时还没有任何东西发布出去。
- **上传了部分文件** —— 直接重跑失败的任务。两个发布步骤都带 `skip-existing: true`，已经上传的文件会被跳过，
  而不是让本次运行失败。
- **上传之后** —— 这个版本已经用掉了。升一个 patch 版本、重新打 tag 再发；在 PyPI 上删除已发布的版本虽然可行，
  但通常不划算。

## 许可

贡献按 [MIT 许可](../license.md) 接受。

## 配图

页面里的图用 Mermaid 写成文本：它能随页面一起翻译，也能在 diff 里审阅。代码块就是普通的 `mermaid`，
`mkdocs.yml` 通过 `pymdownx.superfences` 把它交给主题渲染。

有三条规则来自解析器本身，任意一条写错都会渲染失败：

- `graph`、`end`、`call`、`class`、`style`、`default` 是保留字，绝不能用作节点 id。
- 边标签里的逗号会被当作分隔符：写 `yes attempts left`，不要写 `yes, attempts left`。
- `subgraph` 的标题不能含括号。

`python python/check_docs_diagrams.py` 会用 `mermaid-cli` 真实渲染每个块，因此坏图在上站之前就会失败。
浏览器侧由主题从 CDN 加载 Mermaid 11，支持同样的图类型（`flowchart`、`sequenceDiagram`、`xychart-beta`）。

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
