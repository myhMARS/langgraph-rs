# 安装

<p class="subtitle">环境要求、feature 开关，以及 Python 扩展如何组装。</p>

安装的产物有两种：原生程序链接的 Rust 库，或 `import langgraph_rs` 解析到的 Python 包。两种情况下
引擎完全相同；Python 多出一步组装，因为绑定由「编译扩展 + 纯 Python shim」两部分组成，二者必须位于
同一目录才能真正导入。

## 从源码到可导入的包

两条路径都从 `src/` 出发。原生路径直接链接 crate；Python 路径把同一个 crate 编译成动态库，再把 shim
包在外面。

<figure class="dg">
--8<-- "snippets/diagrams/install-build-pipeline.zh.svg"
<figcaption><strong>图 1。</strong><code>cargo build</code> 把 <code>src/</code> 编译成动态库，<code>build_package.py</code> 再把 shim 复制到该库周围，最后这个目录就是 <code>PYTHONPATH</code> 指向的位置。</figcaption>
</figure>

上排是编译产物：`src/` 经 `cargo build --release` 进入 `target/release`，其中生成的 `cdylib`
（Windows 上是 `langgraph_rs.dll`，其他平台是 `liblanggraph_rs.so`，与 `build_package.py` 的命名
一致）与供原生链接的 `rlib` 并列。下排是 Python 路径：`python/langgraph_rs` 里的 shim、组装脚本，
以及 `target/python/langgraph_rs` 中最终的包。组装脚本复制 shim，并把动态库以 `langgraph_rs.pyd`
（其他平台为 `.so`）的形式放进包内，于是同一个目录同时服务两种导入方式。

shim 不是可选项。`import langgraph_rs` 解析到的是**包**，而包的 `__init__.py` 从自己内部加载编译模块
（`from . import langgraph_rs`）。把裸动态库放进 `PYTHONPATH` 会导入失败，报错信息会指出缺少编译扩展，
并给出重新组装的建议。

## 环境要求

| 要求 | 版本 | 为什么需要 |
|---|---|---|
| Rust | 1.85 及以上 | `Cargo.toml` 设置 `edition = "2024"`、`rust-version = "1.85"` |
| Python | 3.12 及以上 | `pyproject.toml` 声明 `requires-python = ">=3.12"`；扩展是 PyO3 0.29 的 `cdylib` |
| `langchain-core` | 0.3.11 及以上 | shim 在 `BaseMessage`、`RunnableConfig` 与回调类型之上实现 LangGraph 的 API |
| C 工具链 | 任意 | Windows 用 MSVC，Linux 用 `build-essential`，macOS 用 Xcode 命令行工具 |
| SQLite / Redis / Postgres | 可选 | 只有启用了对应后端 feature 才会加载驱动 |

`langchain-core` 是 Python 包的运行期依赖，不是引擎的依赖。缺少它时导入会抛出 `ImportError` 并点名
缺失的发行包，因为 shim 无法构建自己的兼容类型。

## Feature 矩阵

Cargo feature 是编译期开关：它编入额外模块，数据库类 feature 还会引入驱动依赖。本 crate **没有默认
feature**，因此一个普通依赖就包含整套同步引擎 —— `StateGraph`、通道集合、`InMemorySaver`、进程内
中断、流式输出、重试、store 与节点缓存 —— 既不链接 Tokio，也不引入数据库客户端。

<figure class="dg">
--8<-- "snippets/diagrams/install-feature-gates.zh.svg"
<figcaption><strong>图 2。</strong>三个 Python feature 构成一条链 —— <code>python-async</code> 需要 <code>python</code>，而 <code>python</code> 需要 <code>async</code> —— 每个后端 feature 则各自独立。</figcaption>
</figure>

| Feature | 引入的依赖 | 增加的能力 |
|---|---|---|
| *（默认）* | 无 | 同步引擎：`StateGraph`、`CompiledGraph`、通道、检查点、中断、流式输出、`InMemorySaver` / `InMemoryStore` / `InMemoryCache` |
| `async` | `tokio`、`futures` | `tokio_runtime`：`AsyncStateGraph`、`AsyncCompiledGraph`、`AsyncContext`、`async_task`、`async_entrypoint`、`AsyncCheckpointer`、`BlockingSaver` |
| `python` | `pyo3` 与 **`async`** | `adapters::python`，即 PyO3 扩展模块 |
| `python-async` | `python` 与 `pyo3-async-runtimes` | 驱动异步副本的桥，让 `ainvoke` / `astream` 可用 |
| `sqlite` | `rusqlite` | `SqliteSaver`、`SqliteStore`、`SqliteCache`、`LangGraphSqliteSaver`、`LangGraphSqliteReader`；链接系统 SQLite |
| `sqlite-bundled` | `sqlite` 与 `rusqlite/bundled` | 同样的类型，但把 SQLite 编入产物，不依赖系统库 |
| `redis` | `redis` | `RedisSaver`、`RedisStore`、`RedisCache`；`AsyncRedisSaver` 还需 `async` |
| `postgres` | `postgres`、`tokio-postgres` | `PostgresSaver`、`PostgresStore`、`PostgresCache`；`AsyncPostgresSaver` 还需 `async` |
| `msgpack` | crate 自带的编解码 | `interop::checkpoint_to_langgraph_msgpack` 与 `interop::checkpoint_from_langgraph_msgpack` |
| `abi3` | `python` 与 `pyo3/abi3-py312` | 每个平台一个稳定 ABI wheel，而不是每个解释器版本一个 |

有两点值得单独成段。

**`python` 蕴含 `async`。** 绑定为每个已编译图准备了一份异步副本，因此 Tokio 运行时属于 `python`
feature，而不是独立开关。`Cargo.toml` 把它写作 `python = ["dep:pyo3", "async"]`，也没有任何受支持的
构建会在没有该运行时的情况下启用绑定。

**`python-async` 关乎桥，而不关乎引擎。** 只启用 `python` 而不启用 `python-async` 时，包仍能导入，仍能
编译同步图，也仍能运行。缺的只是异步入口：构造 `AsyncStateGraph` 会抛出 `RuntimeError`，说明当前构建
没有 `python-async` feature、异步 API 不可用，并给出重新构建的命令。maturin 构建 wheel 时使用的完整
feature 列表来自 `pyproject.toml` 的 `[tool.maturin]`。

## Rust 项目接入

原生程序需要依赖本 crate 与 `serde`，因为 `State` 要求 `Serialize` 与 `Deserialize`：

```toml
[dependencies]
langgraph-rs = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

通道是无类型 JSON 时，`serde_json` 提供 `Value` 与 `json!`。需要可选能力时，把 feature 写在同一行：

```toml
[dependencies]
langgraph-rs = { version = "0.3", features = ["async", "sqlite", "msgpack"] }
```

仓库自带的示例就是整个 API 的可运行参考。每个示例都是声明过的 `[[example]]` 目标，因此与相同的 feature
集合一起构建：

```bash
cargo run --example docs_quickstart      # examples/quickstart/docs_snippet.rs
cargo run --example quickstart_native    # examples/quickstart/native_demo.rs
```

## Python 安装

Python 包分四步组装。以下命令以仓库根目录为工作目录。

1. **构建扩展。** `python` 会自动带上 `async`，所以这里只需列出后端与检查点编码：

   ```powershell
   cargo build --release --features "python python-async sqlite redis postgres msgpack"
   ```

2. **组装包。** 脚本会复制 shim 与动态库，并打印应当导入的目录：

   ```powershell
   python python/build_package.py --release
   # assembled <repo>\target\python\langgraph_rs from <repo>\target\release\langgraph_rs.dll
   # run with: PYTHONPATH=<repo>\target\python;$PYTHONPATH
   ```

3. **让 `PYTHONPATH` 指向该包。** 可以只对当前进程生效，也可以写进 shell 配置：

   ```powershell
   $env:PYTHONPATH = "<repo>\target\python"
   ```

4. **导入并运行一张图。** 两种模块布局都能解析，扁平名称指向的是同一批对象：

   ```python
   import langgraph_rs as lg
   from langgraph_rs.checkpoint.memory import InMemorySaver
   from langgraph_rs.graph import END, START, StateGraph

   print(lg.__name__)                        # langgraph_rs
   print(StateGraph is lg.StateGraph)        # True

   graph = StateGraph({"value": "last_value"})
   graph.add_node("inc", lambda state: {"value": state["value"] + 1})
   graph.add_edge(START, "inc")
   graph.add_edge("inc", END)

   app = graph.compile(checkpointer=InMemorySaver())
   print(app.invoke({"value": 0}, {"configurable": {"thread_id": "install"}}))   # {'value': 1}
   ```

两种模块布局都可用：扁平式（`langgraph_rs.StateGraph`）与 LangGraph 式
（`langgraph_rs.graph.StateGraph`、`langgraph_rs.checkpoint.memory.InMemorySaver`……）。后者正是「只改
import 行」就能从 `langgraph` 迁移过来的原因；两者是同一批对象的 re-export，这也是上面那条同一性检查
成立的原因。

`pyproject.toml` 同时支持常规安装：它声明 `build-backend = "maturin"`、`python-source = "python"`、
`module-name = "langgraph_rs.langgraph_rs"`，并在 `[tool.maturin]` 下给出 feature 列表，因此
`pip install .` 得到的是同样的「shim + 扩展」布局。

## 使用 release 构建

组装脚本接受 `--release`，而这个参数不是风格偏好。脚本自身的帮助文本给出的代价是 4–5 倍：debug 版引擎
慢 4–5 倍，于是耗时、基准与延迟敏感的测试测到的是构建配置，而不是引擎。因此上文所有记录在案的命令都用
release，包括为片段检查器生成 `target/python` 的那一条。

`--inplace` 解决的是另一类故障。不加它时，扩展只存在于 `target/python/langgraph_rs` 里，于是
`PYTHONPATH=<repo>/python` —— 残留的环境变量，或把 `python/` 放进 `sys.path` 的 IDE —— 会从源码树里
导入 shim，却找不到它旁边的扩展。

<figure class="dg">
--8<-- "snippets/diagrams/install-package-layout.zh.svg"
<figcaption><strong>图 3。</strong>组装好的包里 shim 与编译模块并列存在；裸源码树里只有 shim —— 这正是导入成功与 <code>ImportError</code> 的差别。</figcaption>
</figure>

左栏是第 2 步的结果：`__init__.py`、承载 LangGraph 布局的子包，以及同目录下的 `langgraph_rs.pyd`。
右栏是源码树：适合编辑 shim，但在 `--inplace` 把扩展复制进来之前无法用于导入。`*.pyd` 与 `*.so` 都在
git 忽略列表中，因此复制进来的扩展不会进入提交。

## 验证安装

四项检查，由浅入深。每项都假设 `PYTHONPATH` 已按上文设置。

| 检查 | 命令 | 证明什么 |
|---|---|---|
| 导入 | `python -c "import langgraph_rs; from langgraph_rs.graph import StateGraph; print('import ok')"` | 包、shim 与扩展都能解析 |
| 运行图 | 上一节第 4 步的程序 | 一张图能编译、运行，并在线程上持久化 |
| 绑定测试 | `python -m unittest discover -s python\tests` | 37 个绑定测试模块在组装好的包上通过 |
| 对拍 | `python examples\quickstart\compare.py --check-only` | 快速上手的输出与 Python LangGraph、原生示例一致 |

`python benchmarks\parity.py` 是更深入的对比：它在两个引擎上构建同一批场景，比较可观测行为，并写出
`benchmarks/parity_results.json` 与 `benchmarks/PARITY.md`。该脚本需要安装 LangGraph 本体，因为对照的
是参考实现，而非录制的期望值。

## 该启用哪些 feature

| 场景 | 启用 | 说明 |
|---|---|---|
| 同步服务、CLI 或库 | 无 | `default = []`，不链接 Tokio |
| 异步节点，或需要对 I/O 使用 `await` | `async` | `AsyncStateGraph` 与异步 saver |
| 检查点要跨进程存活，且只在本机 | `sqlite` 或 `sqlite-bundled` | 没有系统 SQLite 时选后者 |
| 多个进程通过网络共享 | `redis` 或 `postgres` | 两者都提供同步与异步 saver |
| 检查点需要与 LangGraph 逐字节互读 | `msgpack` | `interop::checkpoint_to_langgraph_msgpack` |
| 调用方是 Python | `python` 与 `python-async` | 后者是 `ainvoke` / `astream` 的前提 |
| 需要分发的 wheel | `abi3` | 每个平台一个 wheel，覆盖受支持的解释器 |

## 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| `.so` 能导入，但没有 `langgraph_rs.graph` | 只复制了动态库，没有复制 shim | 运行 `python python/build_package.py --release`，不要手工拷贝动态库 |
| `ImportError: the compiled extension is not inside this package` | `PYTHONPATH` 指向源码树 `python/` | 改为指向 `target/python`，或用 `--inplace` 重新组装 |
| 耗时比 README 慢 4–5 倍 | `PYTHONPATH` 上是 debug 构建 | 用 `--release` 重新构建 |
| `RuntimeError: ... no python-async feature` | 扩展只带了 `python` | 加上 `python-async` 重新构建 |
| `libsqlite3-sys` 编译失败 | `sqlite` feature 找不到系统 SQLite | 改用 `sqlite-bundled`，或用 `SQLITE3_LIB_DIR` 指向该库 |
| 两个 `langgraph` 包冲突 | 两个发行包都装了 | 无需处理：`langgraph_rs` 刻意不叫 `langgraph`，可以共存 |

## 下一步

- [快速上手](quickstart.md) — 做一个循环到目标值的计数器图
- [架构](../architecture.md) — 模块地图、superstep 算法与检查点模型
- [概览](../guides/graph-api/index.md) — 把工作流建模为状态、节点与边
