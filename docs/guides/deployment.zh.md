# 部署

<p class="subtitle">构建并分发原生扩展。</p>

扩展是一个原生模块：部署它意味着选定特性组合、构建对应的目标并交付生成的 wheel。没有服务器组件要部署，也没有
运行期配置文件 —— 图与检查点都是应用自己构造的值。

## 构建产物

每个特性组合一次 Cargo 调用，本地使用再加一次组装步骤，wheel 则由 maturin 产出。同一份源码同时得到两者。

<figure class="dg">
--8<-- "snippets/diagrams/deploy-build-matrix.zh.svg"
<figcaption><strong>图 1。</strong>一套 Cargo 特性输入 maturin，产出每个平台一个稳定 ABI 的 wheel 以及源码分发包；打标签之后，测试通过才会发布两者。</figcaption>
</figure>

特性组合是一个部署决定：持久化后端只在对应特性开启时被链接，而发布的 wheel 打开所有后端，使迁移过来的
LangGraph 程序能找到它导入的 saver。`target/python` 是测试与文档导入的组装目录；wheel 是同一个包，只是把扩展
放在里面。

## 构建扩展

本地工作是两条命令：编译扩展，然后把包拷贝到它旁边。

```powershell
cargo build --release --features "python python-async sqlite redis postgres msgpack"
python python/build_package.py --release
```

`build_package.py` 把编译出的模块与 Python shim 一起复制进 `target/python/langgraph_rs`，这正是测试与文档
加载的布局。只拷贝 `.so` 或 `.pyd` 不够：shim 包负责初始化扩展，并以 `from . import langgraph_rs` 导入它。

要得到 wheel，maturin 依据 `pyproject.toml` 完成同样的组装：

```powershell
maturin build --release --out dist
pip install dist/*.whl
```

## 特性开关

| 特性 | 控制什么 |
|---|---|
| *（默认）* | 图引擎、通道、检查点、中断、流式、重试、store 与 cache；不含 Tokio，也不含数据库驱动 |
| `async` | Tokio 运行时适配层：`AsyncStateGraph`、`AsyncCompiledGraph`、异步检查点与 `async_task` |
| `python` | PyO3 扩展；它隐含 `async`，因为绑定为每张图都带一个异步孪生 |
| `python-async` | 把异步图接到 `ainvoke` 与 `astream` 的 PyO3 桥 |
| `sqlite` | `SqliteSaver`、`SqliteStore`、`SqliteCache`，以及按 LangGraph 表结构读写的 reader 与 saver；链接系统 SQLite |
| `sqlite-bundled` | 同样内容，但把 SQLite 编译进扩展；发布的 wheel 使用它 |
| `redis` | `RedisSaver`、`RedisStore`、`RedisCache` |
| `postgres` | `PostgresSaver`、`PostgresStore`、`PostgresCache` |
| `msgpack` | 用于检查点互操作的 MessagePack 编码 |
| `abi3` | 稳定 ABI（`abi3-py312`），一个 wheel 服务所有受支持的解释器 |

持久化后端只在对应特性开启时被链接，因此只用内存的部署编译更少、依赖的系统库也更少。`python` 不是独立开关：
它会带入 `async`。

## wheel 与稳定 ABI

`pyproject.toml` 声明 maturin 为构建后端，从 `python/` 取 Python 源码，并把扩展作为
`langgraph_rs.langgraph_rs` 交付。该文件里的特性列表就是发布使用的组合：

```toml
[tool.maturin]
python-source = "python"
module-name = "langgraph_rs.langgraph_rs"
features = ["python", "python-async", "msgpack", "sqlite-bundled", "redis", "postgres", "abi3"]
```

`abi3` 面向 Python 的稳定 ABI，因此 wheel 名为 `cp312-abi3`，一个文件服务 3.12 及以上的所有 Python，而不是
每个解释器版本一个 wheel。原生模块仍然是平台相关的，Linux、macOS 与 Windows 各自需要构建。同一文件里的
`requires-python = ">=3.12"` 是版本下限。

## 静态 SQLite 与系统库

`sqlite` 特性链接 `libsqlite3`，因此构建机需要开发包 —— CI 作业里是 `libsqlite3-dev`。`sqlite-bundled` 把
SQLite 源码编译进扩展，运行期不需要任何额外库，这也是 wheel 采用它的原因。

系统库不可用时，可以用本地静态构建代替 bundled 特性：

```powershell
$env:SQLITE3_STATIC = "1"
$env:SQLITE3_LIB_DIR = "$env:USERPROFILE\.cargo\sqlite3-lib"
cargo build --release --features "python sqlite"
```

Redis 与 Postgres 客户端是纯 Rust 实现，这两个特性不需要客户端库。数据库本身在运行期通过网络访问。

## 各阶段需要什么

| 阶段 | 需要 | 不需要 |
|---|---|---|
| 构建机 | Rust 工具链、maturin，以及 `sqlite` 特性所需的 SQLite 头文件（`sqlite-bundled` 不需要） | 数据库服务器、模型或任何凭证 |
| 用 wheel 安装的主机 | `pip` 与匹配的平台 | Rust 工具链或编译器 |
| 用 sdist 安装的主机 | Rust 工具链，因为安装过程中要编译扩展 | 预编译的二进制 |
| 部署主机 | wheel 与可达的检查点后端 | 源码树 |

`abi3` wheel 自 Python 3.12 起与解释器版本无关，因此在同一平台上一次构建可服务 3.12、3.13 与 3.14。它仍然与
平台相关，这也是源码分发包存在的原因：为没有对应 wheel 的平台兜底。

## 发布流程

| 阶段 | 运行内容 |
|---|---|
| 每次推送与合并请求 | `fmt + clippy`、核心测试、异步测试、持久化测试、Python 绑定套件、Python 3.12 与 3.14 上的 wheel 作业，以及一个文档作业 |
| `v*` 标签 | `python/check_versions.py` 必须与标签一致，随后构建 wheel 矩阵与源码分发包 |
| 构建之后 | 安装 wheel 并对其运行 Python 套件；源码分发包同样安装并验证 |
| 发布 | wheel 与源码分发包附加到 GitHub Release |
| 上传 | 仅在仓库变量 `PUBLISH_ENABLED` 为 `true` 且仓库是上游仓库时，才依次上传 TestPyPI 与 PyPI |

macOS 两个平台被标记为可选：退役的 runner 镜像不应拖住一个已经交付 Linux、Windows wheel 与源码分发包的发布。
上传是可选开关而不是打标签即自动执行，因此标签先产出 GitHub Release，只有在受信任发布者配置好之后才上传到包
索引。

## 发布前检查

- [ ] 使用 `--release` 构建；debug 构建慢数倍。
- [ ] 只开启部署需要的特性，不多开。
- [ ] SQLite 链接方式与目标一致：自包含 wheel 用 `sqlite-bundled`，否则用 `sqlite` 加系统库。
- [ ] 在干净环境中可以导入，且部署命名的后端都存在。
- [ ] 检查点后端从部署主机可达（[持久化](persistence/index.md)）。
- [ ] 图在启动时编译一次，而不是每个请求一次（[运行本地服务器](local-server.md)）。
- [ ] 上一版本创建的线程仍可恢复（[向后兼容](backward-compatibility.md)）。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("inc", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"n": 0}))      # {'n': 1}
print([name for name in ("SqliteSaver", "RedisSaver", "PostgresSaver") if hasattr(lg, name)])
```

第二行就是特性检查：某个名字不在列表里，说明这个 wheel 没有编译对应后端，解决办法是换特性组合，而不是换导入
路径。

## 下一步

- [可观测性](observability.md) — 流模式、检查点历史与 Rust 侧的逐节点记录
- [向前兼容](backward-compatibility.md) — 部署新版本的图而不打断暂停中的线程
- [前端集成](frontend.md) — 用户界面订阅的流模式
