# 性能报告

<p class="subtitle">测量方法、优化项与当前结果。</p>

本页汇总了 `compatibility-audit.md` 中逐轮记录的性能工作。每个改动在被保留之前都验证过它与 LangGraph
可观察行为一致；看起来更快但改变了语义的改动一律回退 —— 它们列在最后。

## 方法

使用三组独立测量，因为每组回答的问题不同。

<figure class="dg">
--8<-- "snippets/diagrams/perf-method.zh.svg"
<figcaption><strong>图 1。</strong>三组测量支撑每轮一个决定：引擎探针回答运行时本身的开销，
工作流基准回答同一程序在三个引擎上的开销，一致性套件回答行为是否仍然吻合。</figcaption>
</figure>

| 工具 | 测量什么 | 命令 |
|---|---|---|
| `benchmarks/rust/perf_probe.rs` | 引擎内部：单次运行、扇出、保存、读取、历史 | `cargo run --release --example perf_probe --features async` |
| `benchmarks/mega_workflow/bench*.py` | 同一个大工作流（节点、reducer、子图、中断、缓存、重试、延迟节点）在 LangGraph、Python 绑定与原生 API 上的表现，交错执行，含预热与中位数 | `python benchmarks/mega_workflow/bench.py` |
| `benchmarks/parity.py` | 102 个场景的行为等价性**以及**逐场景耗时 | `python benchmarks/parity.py` |

机器是一台 Windows 开发工作站，绝对数值在多次运行之间会浮动约 ±15%。因此比值只在同一次运行内比较，
只有同一会话内的差值才作为结论。

## 时间花在哪里，改了什么

引擎侧，同一进程内、不含 Python：

| 轮次 | 改动 | 证据 |
|---|---|---|
| 1 | 节点状态改为借用而非克隆；O(1) 检查点追加；分页历史 | 30 节点运行 1049 → 529 us |
| 5 | 内存 saver 跳过异步写线程 | 带 checkpointer 的 1 节点运行 94.7 → 16.7 us |
| 6 | 把 `limit` 下推到历史读取 | `history(5)` 33 → 23 us |
| 10 | 检查点以 `Arc` 共享，持久化前不再深拷贝 | 每次保存省去一次 O(state) 拷贝 |
| 11 | 通道写入改为移动；`apply_updates` 单写入快路径 | 30 节点运行 600 → 497 us，保存 19 → 15.5 us |
| 12 | 版本号按「被写入的通道集合」递增，不再逐值深比较 | 256 KB 状态：检查点构建 205.9 → 53.2 us |
| 13 | 快照接管检查点的值 | `get_state` 29 → 26 us，`history(5)` 142 → 128 us |
| 18 | `update_state` 快照基于借用的检查点构建 | `update_state` 35 → 33 us |
| 19 | 读取共享已存检查点（`latest_shared`） | `get_state` 26 → 16 us |
| 20 | 历史读取共享已存检查点 | `history(5)` 113 → 109 us，`aget_state_history(5)` 114 → 97 us |
| 22 | `versions_seen` 条目用 `Arc` 共享 | `versions_for` 7.09 → 3.03 us/次保存，检查点构建 7.50 → 3.46 us |
| 27 | `get_state_history` 返回惰性的 `StateHistory` 序列（LangGraph 的生成器语义） | 420 个检查点上 `len(history)` ~27 ms → 0.037 ms；`history[0]` ~27 ms → 0.13 ms |
| 4 | 并行分支共用进程级工作池 | 扇出 8：471 → ~100-220 us（依赖负载） |

Python 绑定：

| 轮次 | 改动 | 证据 |
|---|---|---|
| 1 | 回调配置按线程缓存，内存 saver 跳过写线程 | — |
| 7 | 每个 OS 线程一个 asyncio 循环，而不是每个节点一个 | 10 节点 `ainvoke` 14.16 → 2.48 ms |
| 14 | 内存 saver 保留内联路径，不再走 `BlockingSaver`（`spawn_blocking` 跳转） | `aupdate_state` 103-114 → 37 us，`aget_state` 51 → 18 us，`ainvoke` 579 → 350 us |
| 15 | 用 `has_thread` 判存在，不再构建快照 | `invoke` 116 → 79-94 us，`ainvoke` 407 → 357 us |
| 16 | 识别 `Command` 不再每次调用都抛异常 | `invoke`（无 checkpointer）45 → 37 us |
| 17 | `operator.add` 的 reducer 在 Rust 内拼接，不再回调 Python | 40 节点列表 reducer 3.45 → 1.67 ms |

## 当前结果

下面两行图给出各阶段**最低**的实测加速比，数据取自其后的阶段表：每个格子是区间的下界，而不是平均值。

<figure class="dg">
--8<-- "snippets/diagrams/perf-speedup-floors.zh.svg"
<figcaption><strong>图 2。</strong>各阶段实测加速比的下界，上方是同步绑定、下方是异步绑定：state
差距最大，update_state 最小，而异步 resume 是唯一低于 5 倍的阶段。</figcaption>
</figure>

跨引擎中位数，连续三轮、每轮 12 组交错套件（`benchmarks/mega_workflow`），取三轮的中位数：

| 阶段 | 同步绑定 | 同步原生 | 异步绑定 | 异步原生 |
|---|---|---|---|---|
| invoke | **14.8-16.8x** | 32.6-53.7x | 4.4-5.9x | 33.7-54.8x |
| resume | **21.5-28.4x** | 34.1-47.9x | 2.5-3.3x | 18.2-32.2x |
| state | **40.8-43.3x** | 33.2-41.8x | **18.0-30.0x** | 29.5-55.9x |
| update_state | **8.6-12.1x** | 19.2-27.7x | **5.8-7.2x** | 15.4-23.2x |
| stream | **16.9-18.2x** | 16.1-23.3x | 4.1-5.0x | 13.6-22.0x |
| batch | **26.0-32.5x** | 33.5-54.2x | **6.1-8.7x** | 28.4-46.5x |

扩展**必须用 release 模式构建**（`cargo build --release --features ...`）之后再复制为
`langgraph_rs.pyd`。下表数字由 `target/release/langgraph_rs.dll` 测得；同一份代码的 debug 构建在
Rust 侧慢 4-5 倍，并会让若干阶段跌到 5 倍以下（10 节点线性链在 debug 下 0.28-0.39 ms，release 下
**0.073 ms**）。

同步绑定六个阶段全部、异步绑定六个阶段中的五个达到或超过 5 倍。剩下的异步离群点是 `resume`
（3.32x），其成本可分解为：

| 组成部分 | 成本 |
|---|---|
| 一次 asyncio 到 Tokio 的唤醒（热态实测，1 节点 `ainvoke`） | ~0.165 ms |
| resume 本身的工作（同一张图经同步绑定） | ~0.12 ms |
| 每节点异步引擎开销（状态克隆、上下文、`FuturesUnordered`） | ~0.02-0.15 ms |

一次错误路径测量给出桥接 0.285 ms，但那个数字包含构造带 traceback 的 Python 异常；热态数字是
~0.165 ms。`await` 本身不花钱：await 一个 `immediate_awaitable` 调用（`aget_state`）耗时 0.006 ms。
所以异步离群点是同步绑定不必付的一次唤醒，而要去掉它就得让节点跑在事件循环线程上，这会改变异步并发
语义，因此没有被采纳。

对热态 `update_state` 的分段剖析（debug 构建，66 us）：read 5.4 us、merge 10.7 us、checkpoint build
20.0 us、snapshot 4.5 us、binding glue 30.4 us。

异步绑定一列受 *已知限制* 中模型的约束：每次调用固定 ~0.25 ms 的 asyncio 到 Tokio 唤醒，加上每次
序列化节点转换 ~61 us，其中节点适配器本身 28 us、每次 superstep 的检查点保存 ~17 us（每次工作流运行
0.30 ms）。要在那里达到 5 倍，就得让节点跑在事件循环线程上，这会改变异步语义；该实验已被回退。

引擎探针，同一会话：

```text
nodes= 1  invoke=   8.1 us   async= 19.4 us   history=3   per-save=6.5 us
nodes=10  invoke=  48.8 us   async=112.5 us   history=12  per-save=9.4 us
nodes=30  invoke= 183.4 us   async=409.4 us   history=32  per-save=12.8 us
fan-out 3: 141 us   fan-out 8: 146 us
get_state 2.1-2.5 us   history(5) 15.1 us   history(limit=50) 192 us
```

一致性：**102/102 个场景等价** —— 四层验证见[兼容性](compatibility.md)。本节过去点名的两个长期差异
（`command_goto` 调度入口点、`messages_stream` 报告非流式模型输出）已修复。非 I/O 场景比 LangGraph 快
3-30 倍；超时场景受计时器约束，SQLite 场景受数据库约束。

## 已知限制

* **异步每次调用的桥接：~105 us。** `pyo3_async_runtimes::future_into_py` 会 spawn 一个 Tokio 任务
  并唤醒 asyncio 循环。在调用线程上急切轮询 future 可把 `ainvoke` 从 357 us 降到 116 us，但它让节点
  代码跑在事件循环线程上：异步 Python 节点会以 "Cannot run the event loop while another loop is
  running" 失败，一个慢的同步节点会阻塞整个循环。已回退。Python 自身跨线程完成 future 的成本是
  171 us，所以这个桥接已经低于语言层面的地板。
* **每次检查点保存一次值拷贝**（`persisted_values`），每个 superstep 一次（`values_to_state`）：引擎
  同时保活着实时映射与检查点。要去掉它，需要 `Checkpoint::values` 支持按通道的 `Arc` 值，而
  `serde_json::Map` 无法表达。
* **历史是惰性的**（`StateHistory`）：与 LangGraph 的生成器一样在迭代时求值，所以在读取已经拿到的
  历史之前删除线程会得到空结果（已与 LangGraph 对照验证）。它额外支持 `len()` 与索引，LangGraph 的
  生成器不支持。
* 上文记录了两处一致性差异；其余在可观察状态上逐字节一致。

## 被回退的实验

| 实验 | 看起来好在哪 | 为什么回退 |
|---|---|---|
| 图 future 的急切首次轮询 | `ainvoke` 357 → 116 us，`aresume` 24 us | 让节点跑在事件循环线程上（异步节点出错，慢同步节点阻塞循环） |
| 异步 `run_superstep` 的单任务快路径 | 87 对 105 us/节点 | 放在中止 `select!` 之外破坏了取消；放进去收益在噪声范围内 |
| 手写 awaitable | 每次调用 ~85 us 对 114 us | 省 29 us 不足以抵消失去取消与 contextvar 保真的代价 |
| 内存 saver 使用 `BlockingSaver` | — | 只为阻塞 saver 保留，内存 saver 已移除（第 14 轮） |

## 如何复现

```powershell
$env:SQLITE3_LIB_DIR="$env:USERPROFILE\.cargo\sqlite3-lib"; $env:SQLITE3_STATIC='1'
cargo build --release --features "python python-async sqlite redis postgres msgpack" --offline
python python/build_package.py --release        # 组装 target/python/langgraph_rs
$env:PYTHONPATH = "$PWD\target\python"
python -m unittest discover -s python\tests      # ~710 tests
python benchmarks\parity.py                      # 102/102 equivalent
cargo run --release --example perf_probe --features async
python benchmarks\mega_workflow\bench.py
python benchmarks\mega_workflow\bench_async.py
```

## 下一步

- [性能审计](performance-audit.md) — 数字背后的审计，包括被回退的实验
- [参与贡献](contributing/index.md) — 构建、测试、代码布局与一次改动的要求
- [常见问题](faq.md) — 常见问题的简短回答
