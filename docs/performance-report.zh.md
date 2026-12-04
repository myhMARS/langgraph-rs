# 性能报告

<p class="subtitle">测量方法、优化项与当前结果。</p>

这是逐轮记录在 `compatibility-audit.md` 里的性能工作汇总。每一项改动在保留前都用 LangGraph 的可观测
行为验证过；看起来更快但改变语义的改动都回退了（列在文末）。

## 方法

用三种独立测量，因为各自回答不同的问题：

| 工具 | 测什么 | 命令 |
| --- | --- | --- |
| `benchmarks/rust/perf_probe.rs` | 引擎内部：单次运行、扇出、落盘、读取、历史 | `cargo run --release --example perf_probe --features async` |
| `benchmarks/mega_workflow/bench*.py` | 同一个大工作流（节点、reducer、子图、中断、缓存、重试、deferred）分别跑在 LangGraph、Python 绑定和原生 API 上，交错执行、预热后取中位数 | `python benchmarks/mega_workflow/bench.py` |
| `benchmarks/parity.py` | 102 个场景的行为等价性**与**单场景耗时 | `python benchmarks/parity.py` |

机器是一台 Windows 开发工作站；绝对值在多次运行间有 ±15% 波动，所以只在同一次运行内比较比值，
只声明同一会话内的增量。

## 时间花在哪里，改了什么

引擎（同进程、无 Python）：

| 轮次 | 改动 | 证据 |
| --- | --- | --- |
| 1 | 节点状态改为借用而非克隆；检查点 O(1) 追加；历史分页 | 30 节点运行 1049 → 529 us |
| 5 | 内存 saver 跳过异步写线程 | 带检查点的单节点运行 94.7 → 16.7 us |
| 6 | 把 `limit` 下推到历史读取 | `history(5)` 33 → 23 us |
| 10 | 检查点以 `Arc` 共享，落盘前不再深拷贝 | 每次保存省掉一次 O(state) 拷贝 |
| 11 | 通道写入改为移动而非克隆；`apply_updates` 单写快速路径 | 30 节点 600 → 497 us，保存 19 → 15.5 us |
| 12 | 版本号由写入的通道集合推导，而非深比较值 | 256 KB 状态：检查点构建 205.9 → 53.2 us |
| 13 | 快照接管检查点的值 | `get_state` 29 → 26 us，`history(5)` 142 → 128 us |
| 18 | `update_state` 的快照基于借用的检查点 | `update_state` 35 → 33 us |
| 19 | 读取共享已存检查点（`latest_shared`） | `get_state` 26 → 16 us |
| 20 | 历史读取共享已存检查点 | `history(5)` 113 → 109 us，`aget_state_history(5)` 114 → 97 us |
| 22 | `versions_seen` 条目用 `Arc` 共享 | `versions_for` 7.09 → 3.03 us/次保存，检查点构建 7.50 → 3.46 us |
| 27 | `get_state_history` 返回惰性 `StateHistory`（对齐 LangGraph 的生成器语义） | 420 个检查点时 `len(history)` 约 27 ms → 0.037 ms；`history[0]` 约 27 ms → 0.13 ms |
| 4 | 并行分支使用进程级工作线程池 | 扇出 8：471 → 约 100-220 us（随负载） |

Python 绑定：

| 轮次 | 改动 | 证据 |
| --- | --- | --- |
| 1 | 回调配置按线程缓存，内存 saver 跳过写线程 | — |
| 7 | 每个 OS 线程一个 asyncio loop，而非每节点一个 | 10 节点 `ainvoke` 14.16 → 2.48 ms |
| 14 | 内存 saver 走内联路径，不再经过 `BlockingSaver` 的 `spawn_blocking` | `aupdate_state` 103-114 → 37 us，`aget_state` 51 → 18 us，`ainvoke` 579 → 350 us |
| 15 | 用 `has_thread` 判断存在性，不再构造快照 | `invoke` 116 → 79-94 us，`ainvoke` 407 → 357 us |
| 16 | `Command` 检测不再每次抛异常 | `invoke`（无检查点）45 → 37 us |
| 17 | `operator.add` reducer 在 Rust 侧拼接，不再回调 Python | 40 节点列表 reducer 3.45 → 1.67 ms |

## 当前结果

下图画出每个阶段**观测到的最低**同步绑定加速比，数据取自下方表格：柱子表示区间的下界，而不是平均值。

```mermaid
xychart-beta
    title "同步绑定：各阶段观测到的最低加速比（倍）"
    x-axis [invoke, resume, state, update_state, stream, batch]
    y-axis "加速比" 0 --> 50
    bar [14.8, 21.5, 40.8, 8.6, 16.9, 26.0]
```

跨引擎中位数，三轮、每轮 12 组交错套件（`benchmarks/mega_workflow`），取三轮中位数：

跨引擎中位数，三轮、每轮 12 组交错套件（`benchmarks/mega_workflow`），取三轮中位数：

扩展**必须用 release 构建**（`cargo build --release --features ...`）再组装成包。下面的数字来自
`target/release/langgraph_rs.dll`；同样代码的 debug 构建在 Rust 侧慢 4-5 倍，会让若干阶段跌破 5x
（debug 的 10 节点线性链 0.28-0.39 ms，而 release 是 **0.073 ms**）。

| 阶段 | 同步绑定 | 同步原生 | 异步绑定 | 异步原生 |
| --- | ---: | ---: | ---: | ---: |
| invoke | **14.8-16.8x** | 32.6-53.7x | 4.4-5.9x | 33.7-54.8x |
| resume | **21.5-28.4x** | 34.1-47.9x | 2.5-3.3x | 18.2-32.2x |
| state | **40.8-43.3x** | 33.2-41.8x | **18.0-30.0x** | 29.5-55.9x |
| update_state | **8.6-12.1x** | 19.2-27.7x | **5.8-7.2x** | 15.4-23.2x |
| stream | **16.9-18.2x** | 16.1-23.3x | 4.1-5.0x | 13.6-22.0x |
| batch | **26.0-32.5x** | 33.5-54.2x | **6.1-8.7x** | 28.4-46.5x |

同步绑定六个阶段全部 ≥5x，异步绑定六分之五 ≥5x。剩下的异步离群点是 `resume`（3.32x），拆解如下：

| 组成 | 成本 |
| --- | ---: |
| 一次 asyncio↔Tokio 唤醒（热态，单节点 `ainvoke` 测得） | 约 0.165 ms |
| resume 本身的工作（同一张图走同步绑定） | 约 0.12 ms |
| 每节点异步引擎开销（状态克隆、上下文、`FuturesUnordered`） | 约 0.02-0.15 ms |

一次错误路径的测量给出 0.285 ms，但那个数字含构造带 traceback 的 Python 异常；热态约 0.165 ms。
`await` 本身是免费的：await 一个 `immediate_awaitable` 调用（`aget_state`）只要 0.006 ms。所以异步
离群点是同步绑定不付的那一次唤醒，去掉它需要把节点跑在事件循环线程上，那会改变异步并发语义，未采用。

热态 `update_state` 的分段剖析（debug 构建共 66 us）：读取 5.4 us、合并 10.7 us、检查点构建 20.0 us、
快照 4.5 us、绑定胶水 30.4 us。

引擎探针（同上一次运行）：

```
nodes= 1  invoke=   8.1 us   async= 19.4 us   history=3   per-save=6.5 us
nodes=10  invoke=  48.8 us   async=112.5 us   history=12  per-save=9.4 us
nodes=30  invoke= 183.4 us   async=409.4 us   history=32  per-save=12.8 us
fan-out 3: 141 us   fan-out 8: 146 us
get_state 2.1-2.5 us   history(5) 15.1 us   history(limit=50) 192 us
```

Parity：**102/102 场景等价**（验证的四层见[兼容性](compatibility.md)）。非 I/O 场景比 LangGraph 快
3-30 倍；超时场景受计时器限制，SQLite 场景受数据库限制。

## 已知上限

* **异步每次调用的桥接约 105 us。** `pyo3_async_runtimes::future_into_py` 会 spawn 一个 Tokio 任务
  并唤醒 asyncio 循环。在调用线程上急切轮询把 `ainvoke` 从 357 降到 116 us，但那样节点就跑在事件循环
  线程上：异步 Python 节点会报 "Cannot run the event loop while another loop is running"，慢的同步节点
  会阻塞循环。已回退。Python 自身的跨线程 future 完成要 171 us，所以这个桥接已经低于语言层的地板。
* **每次保存一次值拷贝**（`persisted_values`），每个 superstep 一次（`values_to_state`）：引擎同时持有
  活 map 和检查点。要消除需要 `Checkpoint::values` 的按通道 `Arc`，而 `serde_json::Map` 表达不了。
* **历史是惰性的**（`StateHistory`）：与 LangGraph 的生成器一样在迭代时解析，所以在读取已取得的历史前
  删除线程会读不到内容（已对 LangGraph 验证）。它额外支持 `len()`/索引，LangGraph 的生成器不支持。
* 行为差异见[兼容性](compatibility.md)；其余被比较的可观测状态完全一致。

## 回退过的实验

| 实验 | 看起来多好 | 为何回退 |
| --- | --- | --- |
| 图 future 的急切首次轮询 | `ainvoke` 357 → 116 us，`aresume` 24 us | 让节点跑在事件循环线程上（异步节点坏掉、慢同步节点阻塞循环） |
| 异步 `run_superstep` 的单任务快速路径 | 87 vs 105 us/节点 | 放在 abort `select!` 之外会破坏取消；放进去收益是噪声 |
| 手写 awaitable | 约 85 us vs 114 us/次 | 省 29 us 不值得丢掉取消与 contextvar 的保真 |
| 为内存 saver 套 `BlockingSaver` | — | 保留给阻塞型 saver，内存 saver 已在第 14 轮移除 |

## 如何复现

```powershell
$env:SQLITE3_LIB_DIR="$env:USERPROFILE\.cargo\sqlite3-lib"; $env:SQLITE3_STATIC='1'
cargo build --release --features "python python-async sqlite redis postgres msgpack" --offline
python python/build_package.py --release        # 组装 target/python/langgraph_rs
$env:PYTHONPATH = "$PWD\target\python"
python -m unittest discover -s python\tests      # 约 710 个测试
python benchmarks\parity.py                      # 102/102 等价
cargo run --release --example perf_probe --features async
python benchmarks\mega_workflow\bench.py
python benchmarks\mega_workflow\bench_async.py
```

## 下一步

- [性能审计](performance-audit.md) — 数字背后的审计，包括被回退的实验
- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
- [常见问题](faq.md) — 常见问题的简短回答
