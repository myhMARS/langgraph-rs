# 架构

<p class="subtitle">模块地图、superstep 算法与检查点模型。</p>

本文说明 `src/` 里的实现：一次运行如何在 superstep 之间推进、写入如何合并、检查点长什么样、中断
如何恢复。英文版对每一步都有更细的代码级描述（用右上角的语言选择器切换）。

## 模块地图

| 路径 | 职责 |
| --- | --- |
| `src/lib.rs` | facade：模块声明与公开 re-export；定义 `START` / `END` 哨兵 |
| `src/_internal/` | 内核：不依赖任何适配器 |
| ├ `state.rs` | `State` / `JsonState`、`StateSchema`、`apply_updates`（**唯一**把写入变成值的地方） |
| ├ `node.rs` | `NodeFn`、`NodeOutput`（writes / `goto` / `Send`）、`Route`、`Task` |
| ├ `error.rs` / `retry.rs` / `timeout.rs` / `usage.rs` / `stream.rs` | 错误、重试策略、超时、用量、流式块 |
| ├ `ports.rs` | `Checkpointer`、`AsyncCheckpointer`、`Store`、`TraceSink` 等端口 |
| ├ `plugin.rs` | 微内核：`Kernel` / `KernelBuilder` / `Plugin` / `ChannelFactory` |
| └ `cache.rs` / `command.rs` / `interop.rs` / `lifecycle.rs` | 节点缓存、`Command`、LangGraph 检查点互通、生命周期事件 |
| `src/channels.rs` | `Channel`（`LastValue` / `Topic` / `Reducer`）与 `reducers::{append, add, messages}` |
| `src/graph/` | `StateGraph` 构建器、`CompiledGraph`、编译与运行选项、快照、线程、Mermaid 渲染 |
| `src/pregel/` | 唯一的 superstep 循环：`run_loop.rs`、`fresh.rs`（开跑落盘）、`checkpointing.rs`、`scheduling.rs`、`superstep.rs`、`pause.rs`、`backend.rs` |
| `src/runtime/` | 线程/任务局部的运行上下文：`interrupt`、`custom`、`current_node`、`control`、managed values |
| `src/adapters/` | 端口实现：`memory`、`sqlite`、`redis`、`postgres`、`tokio_runtime`（`async`）、`python`（PyO3） |
| `src/functional.rs` / `prebuilt.rs` / `managed.rs` / `store.rs` / `config.rs` | 函数式 API、`ToolNode`/`create_react_agent`、managed values、`BaseStore`、config 辅助 |

依赖方向严格向内：`adapters → 内核`。内核只认识 `ports.rs` 里的 trait，从不引用具体适配器；
`lib.rs` 只做 re-export。

## 微内核与六边形架构

- **六边形内核。** `kernel` 是领域逻辑，`adapters` 是基础设施。端口（`kernel::ports::Checkpointer`、
  `TraceSink`）就是那条接缝。`InMemorySaver`（`adapters::memory`）与 PyO3 模块（`adapters::python`）
  实现端口，或把外部调用翻译进领域层。
- **微内核组合。** `Kernel` 持有具名的 `ChannelFactory` 与 `Arc<dyn TraceSink>` 适配器。
  `Kernel::builtin()` 装入 `BuiltinChannels`（`last_value`、`topic`、`append`、`add`、`messages`）；
  `Kernel::builder().with_plugin(..)` 组合下游插件。`Kernel::schema([(name, spec)])` 把插件名变成
  `StateSchema`，于是图定义按名字引用能力，而不是引用构造函数。
- **编译时注入内核。** `CompileOptions::with_kernel(kernel)` 把 trace sink 拷贝进已编译的图；执行器在
  每次节点执行时调用每个 sink。Python 绑定也通过同一个内置内核构建 schema，因此两套 API 解析到的插件名
  一致。
- **扩展规则。** 加策略就实现 `Plugin` 并注册工厂；加持久化或追踪就实现端口，并通过 `CompileOptions`
  或 `Kernel::builder().with_trace_sink(..)` 挂上适配器。内核文件不需要改。

## 各层之间的依赖方向

依赖指向内部：适配器知道内核，而内核只认识自己的端口。

```mermaid
flowchart TB
    subgraph outer["对外接口"]
        lib["lib.rs<br/>重导出"]
        builder["graph/<br/>构建器、已编译的图"]
        pregel["pregel/<br/>superstep 循环"]
    end
    subgraph kernel["_internal，内核"]
        state_rs["state.rs<br/>apply_updates"]
        ports["ports.rs<br/>Checkpointer、Store、TraceSink"]
    end
    subgraph adapters["adapters/"]
        memory["memory"]
        sqlite["sqlite"]
        redis["redis"]
        postgres["postgres"]
        python["python，PyO3"]
    end
    lib --> builder
    builder --> pregel
    pregel --> state_rs
    pregel --> ports
    memory --> ports
    sqlite --> ports
    redis --> ports
    postgres --> ports
    python --> builder
```

## superstep 算法

实现见 `src/pregel/run_loop.rs`：

1. **校验与编译。** 拒绝空图、重名节点、保留名、缺失/重复的入口、指向非节点的边或 path-map 目标。
2. **确定预算。** `config.recursion_limit` 覆盖编译期上限，默认 `10007`（与 LangGraph 一致）；
   有 `thread_id` 却没有 checkpointer 会在动工前报 `MissingCheckpointer`。
3. **播种 `(values, state, tasks, step)`。** 新输入走 `Values`，补丁走 `Updates`（经
   `apply_updates`），恢复则加载检查点、把 `next` 变成任务。
4. **短路。** 没有任务立即返回最终状态。
5. **根检查点。** 绑定线程的新运行写两行：`step 0` 的 `source="input"`（`next=[START]`）和
   `step 1` 的 `source="loop"`（承载入口任务）。
6. **预算检查。** `iteration >= budget` 抛 `Error::RecursionLimit`；计数单位是 superstep，不是节点。
7. **`interrupt_before` 闸门。** 命中则写 `interrupted=true, paused_before=true` 的检查点并暂停。
8. **执行本步。** 单个任务内联，多任务用 `std::thread::scope` 并**按任务顺序 join**；节点错误按
   `RetryPolicy` 重试（中断从不重试）；永久失败 → 有 `add_error_edge` 就转成 handler 任务，否则中止。
9. **记录用量。** 每次执行产出一个 `NodeExecution`（节点、步数、耗时、用量）。
10. **合并。** 按任务顺序折叠写入，`apply_updates` 分通道应用策略；任何合并错误在提交前中止。
11. **调度。** 未 `goto` 的节点先加静态出边，再对合并后的状态求条件边；`goto` 覆盖静态出边；
    去重保留首次出现顺序；`Send` 任务排到下一 superstep 且不参与去重。
12. **`interrupt_after` 闸门。** `step` 自增后写检查点并暂停，`next` 指向暂停节点之后的工作。
13. **循环或结束。** 无后续任务则返回最终状态，否则进入下一轮。

若节点内部中断：检查点保存的是 **superstep 之前**的值和仅被中断的任务；成功兄弟的写入作为 pending
writes 保留，路由种子存进 `deferred_routes`，`goto`/`Send` 目标存进 `resume_tasks` —— 恢复时兄弟
节点不会重跑。

## 通道合并

`apply_updates`（`src/_internal/state.rs`）是写入变成值的唯一入口：

1. 写入按通道分组，保留结果顺序，因此并行执行下分组与报错仍是确定性的。
2. 通道经 schema 解析：严格 schema 拒绝未声明通道（`UnknownChannel`），`StateSchema::dynamic`
   把它们当作 last-value 通道。
3. `LastValue` 在同一步被写多次时抛 `ConcurrentUpdate { channel, nodes }`。
4. `Topic` 要求当前值为空/`null`/数组，然后逐条追加。
5. `Reducer` 无值时从第一次写入开始折叠（`skip = 1`），其余按左到右合并。

named barrier 记录已见写者名，所有预期名字到齐才打开。`NamedBarrierValueAfterFinish` 还维护
独立的 `finished` 标志：终止 superstep 执行 finish pass 后才可用（最终快照显示 `None`）。静态多源
边生成的任务触发名是 `join:<sources>:<target>`。

**为什么 `LastValue` 拒绝并发写。** "最后一个写赢"在并行 superstep 里由线程调度决定，静默选一个会让
结果不可复现；报错把歧义变成确定性的错误，并指出应该声明 reducer。这也保护了检查点契约 —— 恢复时
重放的状态必须是唯一的。reducer 应当纯且与顺序无关。

## 调度与去重

- 按**执行过的节点名**收集后续工作：三个 `Send` worker 都连到 `finish` 时只跑一次。
- 去重只针对节点名：不同边会合并，但两个指向同一节点的 `Send` 不会（各自带 `arg`）。
- 同一节点同时被静态边和 `Send` 触达时会在同一步跑两次；两者都写 `LastValue` 就是并发写错误。
- `NodeOutput::goto` 是覆盖而非追加：返回目标的节点在该步的静态边与条件边都不再生效。
- 路由函数在合并之后求值，每个执行过的源节点求值一次。

## `Send` 扇出

`Send { node, arg }` 由节点内产生，执行器校验目标存在、`arg` 是对象，然后把 `Task { node, input }`
排到下一步。`run_task` 把 `task.input` 反序列化成 `S` 传给节点，于是每个 map 任务有自己的输入；
它们并发执行、经普通通道合并，所以汇总通道必须是 reducer。排队中的任务会写进检查点的 `next`，
因此 map/reduce 中途中断也能恢复。

## 检查点生命周期与数据模型

只有同时具备 `thread_id` 和 checkpointer 时才写检查点：

| 时刻 | `step` | `interrupted` | `paused_before` | `next` |
| --- | --- | --- | --- | --- |
| 新运行开始、尚未跑节点 | 0 | false | false | `[START]`（随后 step 1 承载入口任务） |
| `interrupt_before` 暂停 | 当前 | true | true | 含被暂停节点的任务列表 |
| 节点内部单次 `interrupt()` | 当前（合并前的值） | true | false | 仅被中断的任务；兄弟路由在 `deferred_routes`/`resume_tasks` |
| 一个 superstep 完成 | 当前 + 1 | false | false | 下一步任务 |
| `interrupt_after` 暂停 | 当前 + 1 | true | false | 暂停节点之后的任务 |

字段：`id`（毫秒+序号+步数+哈希的 UUID 形状十六进制，LangGraph 可直接 `bytes.fromhex`）、
`thread_id`、`step`、`values`（所有通道合成一个 JSON 对象）、`next`（`Vec<Task>`）、
`interrupted`、`paused_before`、`parent_id`（构成历史链）、`created_at_millis`。暂停时还带
`deferred_routes`、`resume_tasks`、`completed_tasks`、`goto_sources`。

`DeltaChannel` 是 `values` 完整映射的例外。不到快照步时，检查点省略该通道，把本步的写入批次记录在
`delta_writes`；快照步存 `{"__langgraph_rs_delta_snapshot__": value}`，序列化时编码成 LangGraph 的
`_DeltaSnapshot` MessagePack ext 类型 7。`counters_since_delta_snapshot` 记录 `[updates, supersteps]`，直到下一次快照。读取时从最近快照开始，
重放之后每个检查点的 `delta_writes`，因此 `get_state`、`get_state_history`、resume 和流式 `values`
都看到物化后的值。SQLite 和 custom Python saver 还会把每个 delta 批次写成 LangGraph 的 write 行，
所以 LangGraph 读取本引擎写的非快照检查点时也能重放。原始输入检查点直接保存提交的值，不再经过
reducer。

`InMemorySaver` 的存储可插拔：`CheckpointStorage` / `CheckpointStorageFactory` 定义容器，
`InMemorySaver::with_storage_factory` 负责创建；Python `InMemorySaver(factory=...)` 把自定义
`defaultdict` 风格工厂适配为保存 JSON payload 的 Python mapping。

`InMemorySaver` 用 `Mutex<HashMap<thread, Vec<Checkpoint>>>`，`latest` 取末尾、`history` 反向返回。

`InMemorySaver::new()` 保存结构化检查点，跳过序列化。
`InMemorySaver::with_serializer(Arc<dyn CheckpointSerializer>)` 改为保存 `(type, bytes)`：`put`
时编码，每次读取/history 时解码。Python 侧对应 `InMemorySaver(serde=...)`，通过
`dumps_typed` / `loads_typed` 调用；缺少任一方法的 serializer 会抛 `TypeError`。原生
`SqliteSaver` 也接受这个端口（`open_with_serializer` / `SqliteSaver(path, serde=...)`）：把
serializer 类型标记和十六进制字节写入 `encoding` / `payload` 列，未配置 serializer 时回退到
旧的 JSON payload。`PostgresSaver` 使用同样的 `encoding` / `payload` 列；`RedisSaver` 对自定义编码存
`__langgraph_rs_encoding__:<type>:<hex>`，默认路径仍存普通 JSON。

## 中断与恢复流程

1. 节点调用 `interrupt(payload)`：若上下文里有待用的恢复值就直接返回它，否则返回
   `Err(Error::Interrupt { node, value })`。
2. 执行器把该 superstep 的结果按"中断"处理：写检查点（pre-superstep 值 + 仅被中断任务）。
3. `invoke(Command(resume=...))` 加载检查点，只为被中断的任务重建任务，并把恢复值塞进
   该节点的 `TaskContext`。
4. 节点从头重跑；`interrupt()` 这次返回恢复值，运行继续。

因为节点重跑，**中断前的副作用必须幂等**。

## 流式输出

`StreamChunk` 由执行器同步推给 `FnMut(StreamChunk)` 接收器：

| 变体 | 时机 | payload |
| --- | --- | --- |
| `Usage` | 每个节点、合并写入之前 | `NodeExecution` |
| `Updates` | 每个有写入的节点，按任务顺序 | `{channel: write}` |
| `Custom` | 每次 `custom()` / `push_custom()` | 任意 JSON |
| `Values` | 每个 superstep 合并之后 | 完整状态 |
| `Checkpoint` | 每次落盘 | 检查点 id |
| `Interrupt` | 返回 `Error::Interrupt` 之前 | payload（静态断点为 `null`） |

一个 superstep 内的顺序是：`Usage`/`Custom`/`Updates`（任务顺序）→ `Values` → `Checkpoint` →
可选的 `Interrupt`。`stream` 收集块；`stream_with` 返回最终状态，但中断时仍先交付已产生的块。
节点中断前调用的 `custom()` 会丢失（失败任务的结果被丢弃）。

## 用量统计

每次节点执行产生 `NodeExecution { node, step, duration_millis, usage }`：

- **耗时**由 `run_task` 在节点调用前后测量，节点不报任何东西也有值；
- **上报用量**：节点内 `record_usage` / `record_tokens`，或 `NodeOutput::with_usage`；多次记录按
  `Usage::merge` 相加（token 与成本累加，model 取第一个非空，metadata 合并）；
- **聚合**：`RunReport` 提供 `usage_by_node()`、`total_usage()`、`total_tokens()`、`total_cost_usd()`；
  `CompiledGraph::run` 返回 `RunOutcome`（状态 + 报告），`invoke` 只返回状态；
- **实时**：`StreamChunk::Usage` 在每个节点合并前发出；报告不落盘，恢复的运行只报它真正执行过的节点。

Python 侧通过 `__usage__` 返回键与 `compiled.run(...)["report"]` 暴露同样能力。

## Python 绑定

由 `python` feature 启用（PyO3，`extension-module`），是一层薄翻译：

- **状态**：Python 用 `JsonState`，dict 进、dict 出；`StateGraph(schema)` 把通道名映射到内置策略，
  `None` 表示动态（宽容）schema。
- **节点与路由**：`Py<PyAny>` 可调用对象被包进与 Rust 相同的 `NodeFn`/路由闭包；返回值里的保留键
  `__goto__` / `__usage__` 一并转成 `NodeOutput`。
- **GIL**：`CompiledGraph` 的方法在引擎调用外 `py.detach(...)`，节点执行时各自 `Python::attach`，
  避免调用线程与 scoped 线程死锁。
- **中断**：`langgraph_rs.interrupt(payload)` 调 Rust 的 `context::interrupt`；暂停以
  `__interrupt__` payload 出现在返回状态里，`Command(resume=...)` 把答案喂回被重跑的节点。
- **形状**：`invoke` 返回状态 dict（暂停时附 `__interrupt__`），`stream` 返回块，状态查询返回快照。

## 重试、错误路由与子图

- **重试**：`set_retry` / `add_node_with_retry` 挂 `RetryPolicy`（次数、初始退避、倍数、上限）；
  `run_task` 循环尝试、其间 sleep，累计所有尝试的用量，中断则短路重试。
- **错误路由**：`add_error_edge(from, handler)` 注册兜底节点；永久失败后记录失败、把 handler 任务排到
  下一步、跳过该节点的出边。handler 通过 `last_error()` 看到失败；失败随检查点传播，恢复后仍可见。
- **子图**：`add_subgraph(name, compiled)` 把编译好的图包成普通节点：用父状态调用子图，比较前后序列化
  状态，对每个变化的通道发出 `replace` 写入（绕过 reducer，避免父通道被追加两次）。替换在常规合并之后
  应用，严格 schema 仍会校验通道已声明。

## 异步适配器（Tokio）

`src/adapters/tokio_runtime/` 复用同一套内核循环，提供 `AsyncStateGraph` / `AsyncCompiledGraph` /
`AsyncContext`：节点是异步闭包、按值接收状态，superstep 以 Tokio 任务运行，`AsyncBackend` 实现与同步
后端相同的 `PregelBackend`。取消语义见[异步](guides/async.md)。

## 节点级缓存

`CachePolicy`（TTL + 自定义 key）挂在节点上；命中时直接复用上一次的 `CachedOutput`，不再调用节点。
`NodeCache` 是端口，`InMemoryCache` / `SqliteCache` / `RedisCache` / `PostgresCache` 是适配器。

## 可视化

`to_mermaid()` 在同步与异步的编译图上都可用，输出与 LangGraph 的 `draw_mermaid()` 形状一致；
`draw_png()` 需要本地安装 graphviz。

## 持久化 Checkpointer

`SqliteSaver` / `RedisSaver` / `PostgresSaver` 把 JSON 检查点按线程索引存放，支持 `latest` / `history` /
`prune_thread` / `delete_thread`；异步侧对应 `AsyncRedisSaver` / `AsyncPostgresSaver`（SQLite 通过
`BlockingSaver` 包装）。与 LangGraph 的互通见[持久化](guides/persistence/index.md)。

## 扩展点

- **`Plugin` / `ChannelFactory`**：注册新的通道规格，`Kernel::builder().with_plugin(...)` 安装。
- **`TraceSink`**：接收 `NodeExecution` 记录，用于接自家观测系统。
- **`Checkpointer` / `Store` / `NodeCache`**：实现端口即可替换后端。
- **`StateSchema`**：`dynamic()` 宽容，`declared_channels()` 严格丢弃未声明键。

## 已知限制与差异

实现层面的补充说明（行为差异以[兼容性](compatibility.md)为准）：

- 同步引擎使用线程局部上下文：`interrupt()`、`custom()`、`current_node()` 只在执行线程上有效。
- 异步适配器的节点按值接收状态（每次执行一次克隆）。
- 持久化 saver 同步阻塞；Redis 条目默认无 TTL。
- 单个中断保留合并前的值，成功兄弟的写入作为 pending writes；多个中断则立即提交兄弟的值。
- 中断的节点会从头重跑，副作用必须幂等。
- 检查点 id 是 UUID 形状的十六进制，不是历史上的 `thread-step-sequence` 形式。
- reducer 错误目前不带节点名（`Error::Other`），节点错误则包成 `Error::Node`。
- 退避 sleep 发生在任务线程上；每个 handler 每步只路由一次失败。

## 下一步

- [概览](guides/graph-api/index.md) — 把工作流建模为状态、节点与边
- [Graph API 建设清单](guides/graph-api/checklist.md) — 一张能跑的图需要的决定，做成清单
- [定义与更新状态](guides/graph-api/state.md) — 声明通道、reducer、消息与 schema 分层
