# 部署

<p class="subtitle">构建与分发这个原生扩展。</p>

这个扩展是一个原生模块：部署意味着为目标平台构建并分发产物。没有需要部署的服务端组件。

## 构建产出什么

每个 feature 组合一次 cargo 调用，再加一次装配；分发的 wheel 就是这两个产物的打包。

```mermaid
flowchart LR
    features{"用哪些 feature"} --> memory["仅 python<br/>纯内存"]
    features --> backends["python、sqlite、<br/>redis、postgres"]
    memory --> build["cargo build --release"]
    backends --> build
    build --> ext["编译好的扩展"]
    ext --> package["build_package.py<br/>target/python"]
    ext --> wheel["maturin build<br/>生成 wheel"]
    package --> tests["测试与文档"]
    wheel --> deploy["在主机上 pip install"]
```

feature 组合是部署决策：只有打开对应 feature 时，持久化后端才会被链接进来。

## 构建扩展

构建是一次 cargo 加一次组装：

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
```

`build_package.py` 把编译好的模块放到 Python 源码旁边（`target/python/langgraph_rs`），测试与文档用的就是
这个布局。只复制 `.so` 是不够的：shim 模块负责初始化扩展。

## Feature 开关

| Feature | 增加的能力 |
|---|---|
| `python` | PyO3 模块（`import langgraph_rs`） |
| `python-async` | 异步节点与 `AsyncStateGraph` |
| `sqlite` | `SqliteSaver` / `SqliteStore`；链接系统 SQLite |
| `sqlite-bundled` | 同上，但把 SQLite 编入 —— 发布出去的 wheel 用的就是这个 |
| `redis` | `RedisSaver` / `RedisStore` |
| `postgres` | `PostgresSaver` / `PostgresStore` |
| `msgpack` | 检查点的 MessagePack 序列化 |

在 crate 层面每个 feature 都是可选的；Python 包用全部 feature 构建。持久化后端只在其 feature 启用时才被
链接，因此只需要内存的部署编译得更少。

## 静态 SQLite

预编译 SQLite 可以让 wheel 自包含。本仓库自己的构建使用静态库：

```powershell
$env:SQLITE3_STATIC = "1"
$env:SQLITE3_LIB_DIR = "$env:USERPROFILE\.cargo\sqlite3-lib"
cargo build --release --features "python sqlite"
```

不设 `SQLITE3_STATIC` 时，链接期需要系统 SQLite，运行期也需要匹配的版本。

## Wheel

`pyproject.toml` 把 maturin 声明为构建后端。包由 `python/` 装配，编译好的模块作为
`langgraph_rs.langgraph_rs` 随包分发：

```toml
[build-system]
requires = ["maturin>=1.7,<2.0"]
build-backend = "maturin"

[tool.maturin]
python-source = "python"
module-name = "langgraph_rs.langgraph_rs"
features = ["python", "python-async", "msgpack", "sqlite-bundled", "redis", "postgres", "abi3"]
```

`abi3` 面向 Python 的稳定 ABI，因此每个平台一个 wheel 就能覆盖 3.12 以上的所有版本，而不是每个解释器版本
一个。`maturin build --release` 在本地产出这个 wheel；原生模块仍然与平台绑定，Linux、macOS、Windows 各自
需要构建。`.github/workflows/release.yml` 在 `v*` 标签上构建这五个平台、安装 wheel 并跑 Python 测试，然后
通过 trusted publishing 发布到 TestPyPI 与 PyPI。仓库自己的测试用 `cargo build` 构建、用
`build_package.py` 装配。

## 发布前的检查

- [ ] 用 `--release` 构建；debug 构建会慢数倍。
- [ ] 只启用部署需要的 feature。
- [ ] SQLite 的链接方式与目标一致（自包含 wheel 用静态库）。
- [ ] 在干净环境里 `python -c "import langgraph_rs"` 可用。
- [ ] 部署主机能访问 checkpointer 后端（见[持久化](persistence/index.md)）。
- [ ] 图在启动时编译一次，而不是每个请求编译（见[本地运行一个服务](local-server.md)）。

## 下一步

- [可观测性](observability.md) — 流模式、检查点历史，以及 Rust 侧的逐节点记录
- [向前兼容](backward-compatibility.md) — 在不打断暂停线程的前提下上线新的图版本
- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
