# 安装

<p class="subtitle">环境要求、feature 开关，以及 Python 扩展如何组装。</p>

## 从 crate 到可导入的包

产出两个东西：供原生使用的 Rust 库，以及供 `import` 的、装配好的 Python 包。

```mermaid
flowchart LR
    src["src/（Rust）"] --> cargo["cargo build<br/>--features python ..."]
    cargo --> dll["target/release<br/>编译好的扩展"]
    dll --> assemble["build_package.py"]
    shim["python/langgraph_rs<br/>shim 层"] --> assemble
    assemble --> package["target/python/langgraph_rs<br/>shim + 扩展"]
    package --> import["import langgraph_rs"]
```

shim 不是可选项：`import langgraph_rs` 解析到的是这个包，而包从自己内部加载编译好的模块。

## 环境要求

- **Rust 1.85+**（本 crate 使用 edition 2024）。
- 想用 Python 绑定则需要 **Python 3.12+**；扩展是基于 PyO3 0.29 的 `cdylib`。
- C 工具链（Windows 用 MSVC，Linux 用 `build-essential`，macOS 用 Xcode CLT）。
- SQLite / Redis / Postgres 都是可选的 —— 仅启用的 feature 需要对应依赖。

## Rust

```toml
[dependencies]
langgraph-rs = "0.1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

可用 feature（全部可选）：

| Feature | 增加的能力 |
|---|---|
| `async` | Tokio 适配层：`AsyncStateGraph`、异步节点、异步 saver |
| `sqlite` | `SqliteSaver`、`SqliteStore`、`SqliteCache`；链接系统 SQLite |
| `sqlite-bundled` | 同上，但把 SQLite 编进扩展 —— 不依赖系统库 |
| `redis` | `RedisSaver`、`RedisStore`、`RedisCache` |
| `postgres` | `PostgresSaver`、`PostgresStore` |
| `msgpack` | 与 LangGraph 兼容的 MessagePack 检查点字节 |
| `python` | PyO3 绑定（`langgraph_rs`） |
| `python-async` | Python 侧的 `AsyncStateGraph` 与异步辅助 |

绑定为每个已编译图准备了一份异步副本，因此 `python` 会一并启用 Tokio 运行时；`python-async` 则加上
PyO3 桥，让 `ainvoke` / `astream` 能驱动它。没有这个桥时包仍能导入并运行同步图：`AsyncStateGraph(...)`
和返回协程的节点都会报错并点名缺失的 feature。发布出去的 wheel 两个 feature 都启用。

```bash
cargo build --release --features "async sqlite msgpack"
```

## Python

绑定由"原生扩展 + 纯 Python 包"两部分组成。这个包把 LangGraph 的 API 建立在 `langchain-core` 的类型之上
（`BaseMessage`、`RunnableConfig`、`BaseCallbackHandler` 以及图渲染辅助类），因此 `langchain-core` 是运行期
依赖：

```bash
pip install "langchain-core>=0.3.11"     # 或：uv add langchain-core
```

缺少它时，`import langgraph_rs` 会抛出点名该包的 `ImportError`。执行引擎本身在 Rust 里，`langchain-core`
提供的是兼容层所依据的 Python 侧类型。

两部分用一个脚本组装。**务必使用 release 构建** ——
debug 版引擎慢 4–5 倍，会让所有基准和时序测试失去意义。

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release      # 产出 target/python/langgraph_rs
# 加上 --inplace 还会把扩展复制进 python/langgraph_rs，这样直接导入源码树（残留的
# PYTHONPATH=<repo>/python，或 IDE 把 python/ 当作源码根）也能工作
$env:PYTHONPATH = "<repo>\target\python"
```

```python
import langgraph_rs
from langgraph_rs.graph import StateGraph, START, END
from langgraph_rs.checkpoint.memory import InMemorySaver
```

两种模块布局都可用：扁平式（`langgraph_rs.StateGraph`）与 LangGraph 式
（`langgraph_rs.graph.StateGraph`、`langgraph_rs.checkpoint.memory.InMemorySaver`……）。
后者正是"只改 import 行"能成立的原因。

### 使用 maturin

```bash
pip install maturin
maturin develop --release --features "python python-async"
```

## 验证安装

```powershell
python -m unittest discover -s python\tests    # 约 700 个测试
python benchmarks\parity.py                    # 与真实 LangGraph 逐项比对
python examples\quickstart\compare.py --check-only
```

## 常见问题

| 现象 | 原因 |
|---|---|
| `import langgraph_rs` 能找到 `.so`，但没有 `langgraph_rs.graph` | 没有组装成包：应运行 `python python/build_package.py --release`，而不是直接拷贝动态库 |
| 耗时比 README 慢 4–5 倍 | 用了 debug 构建；改用 `--release` |
| `libsqlite3-sys` 编译失败 | 改用 `sqlite-bundled`，或安装系统库并把 `SQLITE3_LIB_DIR` 指向它 |
| 两个 `langgraph` 包冲突 | `langgraph_rs` 刻意**不叫** `langgraph`，两者可以共存 |

## 下一步

- [快速上手](quickstart.md) — 做一个循环到目标值的计数器图
- [架构](../architecture.md) — 模块地图、superstep 算法与检查点模型
- [概览](../guides/graph-api/index.md) — 把工作流建模为状态、节点与边
