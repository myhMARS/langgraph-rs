# 架构

<p class="subtitle">模块地图、superstep 算法与检查点模型。</p>

`langgraph-rs` 用一个循环执行图：取出本轮调度的任务、运行其节点、合并写入、让边选出下一批任务、写
检查点，然后重复。`src/` 里其余的东西，要么是喂给这个循环的声明，要么是观察它的适配器。

本页面向贡献者，也面向需要精确执行语义的读者：模块之间如何依赖、一个 super-step 内部发生什么，以及
一个检查点记录了什么。

## crate 的形态

本 crate 是「内核 + 适配器」，二者通过端口 trait 接线：内核持有图模型、通道策略与 super-step 循环，
从不提及数据库、运行时或语言绑定。

<figure class="dg">
--8<-- "snippets/diagrams/arch-module-map.zh.svg"
<figcaption><strong>图 1。</strong>公共接口调用内核，内核定义端口，每个适配器实现一个端口 —— 于是持久化、追踪与 Python 绑定都在引擎之外。</figcaption>
</figure>

三层读作一条依赖规则。公共接口（`graph/`、`pregel/`、`runtime/`）调用内核（`_internal/state.rs`、
`ports.rs`、`plugin.rs`），适配器（`memory`、数据库 saver、`tokio_runtime`、`python`）实现内核声明的
trait。箭头因此一律向内，而内核自己没有向下的箭头：它从不 import 适配器，`src/lib.rs` 只是声明模块、
并 re-export 扁平接口的门面。

由此得到三个推论：

- **持久化是 trait，不是依赖。** `ports.rs` 里的 `Checkpointer` 就是引擎需要的全部契约；
  `InMemorySaver`、`SqliteSaver`、`RedisSaver`、`PostgresSaver` 处于同一层级。
- **同一个循环服务两套 API。** `pregel/run_loop.rs` 是 crate 里唯一的循环。异步适配器只是换了运行
  super-step 的后端，而不是另写一套调度或检查点实现。
- **通道行为按名字解析。** schema 里存的是通道*规格*，由 `Kernel` 把名字变成 `Channel`，Python 绑定
  与 Rust API 因此命中同一批策略。

## 模块地图

| 路径 | 职责 |
|---|---|
| `src/lib.rs` | 门面：模块声明、扁平 re-export、`START` / `END` |
| `src/_internal/` | 内核，不依赖任何适配器 |
| ├ `state.rs` | `State` / `JsonState`、`StateSchema`、`apply_updates`（**唯一**把写入变成值的地方） |
| ├ `node.rs` | `NodeFn`、`NodeOutput`、`Route`、`PathMap`、`Send`、`Task` |
| ├ `command.rs` | `Command`：`resume`、`goto`、`update`、`send` |
| ├ `error.rs` | `Error`、`Interrupt`、`NodeFailure` |
| ├ `ports.rs` | `Checkpointer`、`AsyncCheckpointer`、`CheckpointSerializer`、`Store`、`TraceSink` |
| ├ `plugin.rs` | 微内核：`Kernel`、`KernelBuilder`、`Plugin`、`ChannelFactory` |
| ├ `stream.rs` | `StreamChunk`、`StreamMode` |
| ├ `retry.rs`、`timeout.rs`、`cache.rs`、`usage.rs` | 策略、缓存输出、用量记录 |
| ├ `interop.rs` | LangGraph 检查点转换与 MessagePack 编解码 |
| └ `lifecycle.rs` | 生命周期事件 |
| `src/channels.rs` | `Channel` 策略与 `reducers::{append, add, messages}` |
| `src/checkpoint.rs` | `Checkpoint`、`PendingWrite`、检查点 id 生成 |
| `src/graph/` | `StateGraph` 构建器、`CompiledGraph`、运行选项、快照、线程、可视化 |
| `src/pregel/` | 循环及其部件：`run_loop`、`start`、`fresh`、`step`、`superstep`、`scheduling`、`checkpointing`、`pause`、`backend`、`pool` |
| `src/runtime/` | 线程/任务局部的运行上下文：`interrupt`、`custom`、managed values、`RunControl` |
| `src/adapters/` | 端口实现：`memory`、`sqlite`、`redis`、`postgres`、`tokio_runtime`（feature `async`）、`python`（PyO3）、`async_checkpointer` |
| `src/functional.rs`、`prebuilt.rs`、`managed.rs`、`store.rs`、`config.rs`、`types.rs` | 函数式 API、`ToolNode` / `create_react_agent`、managed values、`BaseStore`、config 辅助、LangGraph 形状的 re-export 包 |

`pregel` 之所以声明为 `pub mod`，是因为 `graph/` 与异步适配器位于兄弟模块；但它内部的每个子模块都是
`pub(crate)`：引擎通过 `CompiledGraph` 触达，这个模块里没有可写的公开项。

## 端口与微内核

端口是内核依赖的窄契约；插件是内核在构建 schema 时按名字解析的工厂。两者一起让引擎里没有
「如果后端是……」这类分支。

- **六边形内核。** `kernel` 是领域逻辑，`adapters` 是基础设施。接缝就是 `Checkpointer` 与 `TraceSink`；
  `InMemorySaver` 与 PyO3 模块实现它们，或把外部调用翻译进领域层。
- **微内核组合。** `Kernel` 持有具名 `ChannelFactory` 与 `Arc<dyn TraceSink>` 接收器。
  `Kernel::builtin()` 装入 `BuiltinChannels`，注册 `last_value`、`topic`、`topic_accumulate`、
  `topic_current`、`topic_no_accumulate`、`append`、`add`、`messages`、`any_value`、
  `ephemeral_value`、`untracked_value`、`delta` 与 `last_value_after_finish`。
  `Kernel::schema([(name, spec)])` 把这些名字变成 `StateSchema`，于是图定义按名字引用能力，而不是引用
  构造函数。
- **编译时注入内核。** `CompileOptions::with_kernel(kernel)` 把 trace sink 复制进已编译的图，执行器在
  每次节点执行时调用每个 sink。
- **扩展规则。** 加通道策略就实现 `Plugin` 并注册工厂；加持久化或追踪就实现端口，并通过
  `CompileOptions` 或 `Kernel::builder()` 挂上适配器。两种情况都不需要改动内核文件。

## superstep 算法

super-step 是 `pregel::run_loop` 的一次迭代：运行一批节点、合并它们的写入、再决定下一批跑谁的单位。
递归上限统计的就是 super-step 的个数，每次迭代写一个检查点。

<figure class="dg">
--8<-- "snippets/diagrams/arch-super-step-loop.zh.svg"
<figcaption><strong>图 2。</strong>一次迭代：检查预算、执行暂停闸门、运行已调度的任务、合并、调度、写检查点，然后决定继续循环还是返回最终状态。</figcaption>
</figure>

各阶段按实现顺序如下：

1. **播种运行。** `Values` 把带类型的输入序列化成通道值并构建入口任务，同时过滤 `END`。`Updates` 从
   空通道映射开始，经 `apply_updates` 应用补丁再反序列化。`Resume` 加载指定或最新的检查点、把它记为
   parent，应用可选补丁，并把恢复值盖到每个待办任务上。
2. **短路。** 没有待办任务就立即返回状态，这也是 `continue_thread` 对已结束线程是空操作、直接返回最终
   状态的原因。
3. **根检查点。** 绑定线程的新运行先写一个 `step 0`、`source="input"` 的检查点（`next` 是伪任务
   `[START]`，`parent_id` 是该线程此前最新的检查点），再写承载入口任务的那个。历史因此从第一个节点
   运行之前开始。
4. **确定预算。** `RunConfig::recursion_limit` 覆盖编译期上限，后者是 `DEFAULT_RECURSION_LIMIT`
   （10007），可被 `LANGGRAPH_DEFAULT_RECURSION_LIMIT` 覆盖。`iteration >= budget` 抛
   `Error::RecursionLimit`。
5. **执行 `interrupt_before`。** 第一个命中的任务暂停运行：检查点记录 `interrupted = true` 与
   `paused_before = true`，发出 payload 为 `null` 的 `Interrupt` 块，调用返回 `Error::Interrupt`。
6. **运行本步。** 单个任务内联执行。两个及以上任务走进程级线程池 —— 大小取自可用并行度并夹在
   `2..=16` —— 嵌套运行无法使用线程池时回退到 `std::thread::scope`；结果**按任务顺序**收集，以保证
   后续合并的确定性。每个任务选出自己的节点，`Send` 任务取 `task.input`，其余取状态的克隆，装上运行
   上下文后调用节点。
7. **处理失败。** 节点错误按该节点的 `RetryPolicy` 重试，中断从不重试。永久失败变成
   `NodeFailure { node, message, attempts }`：有 `add_error_edge` 处理器就排成处理器任务，否则运行以
   `Error::Node` 中止。
8. **记录用量。** `record_usage` / `record_tokens` 调用与 `NodeOutput::with_usage` 的值合并成一个
   `Usage`。每次执行产生一个 `NodeExecution`（节点、步号、耗时、尝试次数、用量），追加到运行报告，
   并以 `StreamChunk::Usage` 发出。
9. **合并。** 结果按任务顺序折叠，`apply_updates` 按通道分组应用各自策略；任何合并错误都会在提交之前
   中止。值被反序列化回 `S`，并以 `StreamChunk::Values` 发出。
10. **调度。** 对每个未调用 `goto` 的执行过的节点，先加静态出边，再对合并后的状态求条件边，最后处理
    `goto` 目标。`END` 与 `START` 被丢弃，名字按首次出现顺序去重；`Send` 任务跳过去重，因为各自带着
    自己的输入。
11. **执行 `interrupt_after`。** 步号自增，检查点以 `next = next_tasks` 与 `interrupted = true` 写入，
    随后发出 `Interrupt` 块并返回错误，于是 `continue_thread` 从暂停节点之后的工作继续。
12. **循环或结束。** `next_tasks` 为空则返回最终的带类型状态，否则它成为下一轮的任务列表。

节点内部抛中断时还有一条额外规则，见[中断与恢复](#interrupt-and-resume)：检查点保存的是**本轮合并之前**的值与
仅被中断的任务，因此成功完成的兄弟节点不会重跑。

## 通道合并

`src/_internal/state.rs` 里的 `apply_updates` 是写入变成值的唯一入口。引擎中的每次合并 —— 节点输出、
输入补丁、恢复补丁、子图发布 —— 都经过它。

它处理的状态类型必须满足 `Clone + Default + Serialize + DeserializeOwned`。`Default` 用来填补检查点
里缺失的通道；serde 的两个约束让合并在 JSON 层面进行：状态在每个边界上都要与 `Map<String, Value>`
互转，这也是它必须序列化成对象、而不能是列表或标量的原因。

1. 写入按通道分组进 `IndexMap<channel, (values, nodes)>`，保留结果顺序。由于 superstep 按任务顺序
   join，即使节点并行执行，分组与报错信息也是确定性的。
2. 每个通道经 schema 解析。严格 schema 对未声明通道抛 `Error::UnknownChannel`；
   `StateSchema::dynamic` 把未声明的名字当作 last-value 通道；`StateSchema::declared_channels` 静默
   丢弃该写入。
3. 同一 super-step 内写入 `LastValue` 超过一次时抛
   `Error::ConcurrentUpdate { channel, nodes, kind }`，否则保留那一次写入。
4. `Topic` 要求当前值缺失、为 `null` 或为数组，然后逐条追加。展平后为空的更新会丢弃该通道，而不是
   物化成 `[]`。
5. `Reducer` 与 `Delta` 每个 super-step 只调用一次 reducer，第二个参数是本轮的写入批次；没有存量值时
   从第一次写入开始折叠。这种批处理正是 `reducers::append_batch` 与 `reducers::append` 并存的原因。
6. named barrier 记录已见写者名，所有预期名字到齐才打开。`NamedBarrierValueAfterFinish` 另有
   `finished` 标志，因此通道要等终止 super-step 执行完 finish pass 才可用。静态多源边会以
   `join:<sources>:<target>` 为触发名装上这样的 barrier。

**为什么 `LastValue` 拒绝并发写。** 「最后一个写赢」依赖顺序，而在并行 super-step 里「最后」由线程调度
决定：静默选一个会让结果不可复现，表面上却像是对的。拒绝写入把这种歧义变成确定性错误，点名冲突的节点
并指出修法 —— 为该通道声明 reducer。它同时保护了检查点契约：一个检查点必须代表唯一无歧义的状态，因为
恢复会重放它。reducer 同样必须纯且与顺序无关；依赖到达顺序的 reducer 会继承任务顺序，其稳定性只在图
不变时成立。

## 调度与去重

- 后续工作按**执行过的节点名**收集，而不是按任务。三个 `Send` worker 都连到 `finish` 时会收集三次，
  由一个 `HashSet` 游标折叠，于是下一 super-step 只跑一次。
- 去重只看节点名：不同边会合并成一个任务，但两个指向同一节点的 `Send` 不会，因为各自带着 `arg`。
- 同一节点同时被静态边与 `Send` 触达时，会在同一 super-step 里跑两次 —— 一次用状态，一次用覆盖值。
  若两者都写同一个 `LastValue` 通道，就是 `ConcurrentUpdate`。
- `NodeOutput::goto` 是覆盖而非追加：返回了目标的节点，该步的静态边与条件边都不再生效。
- 路由函数在合并之后运行，每个执行过的源节点求值一次，因此读到的是 superstep 之后的状态。
- 延迟节点（`add_node_deferred`、`set_deferred`）要等该步的常规工作耗尽后才运行。

## `Send` 扇出

`Send { node, arg }` 由节点内的 `NodeOutput::send` 产生，或由路由函数通过 `Route::sends` 产生。执行器
校验目标节点与 payload，然后为下一个 super-step 排入 `Task { node, input }`。对象形式的 `arg` 成为
该任务的状态覆盖；非对象 `arg` 作为 raw input 按标量读取；`arg: None` 表示用当前状态运行该节点。

扇出任务并发执行，并经普通通道合并，因此汇总通道必须是 reducer。每个任务都写进检查点的 `next` 列表，
这正是 map/reduce 中途中断仍可恢复的原因。

## 检查点模型

检查点是某条线程某一刻的持久记录：通道值、仍在排队的任务，以及把一串检查点连成历史的链接。

<figure class="dg">
--8<-- "snippets/diagrams/arch-checkpoint-sequence.zh.svg"
<figcaption><strong>图 3。</strong>一条线程就是一条由 parent 串起来的历史：被播种的输入、每个 super-step 一个检查点、保留待办任务的暂停检查点，以及从它继续的恢复。</figcaption>
</figure>

只有同时存在 checkpointer 与线程时才写检查点。会产生检查点的五个时刻，差别在四个字段上：

| 时刻 | `step` | `interrupted` | `paused_before` | `next` |
|---|---|---|---|---|
| 新运行开始、尚未跑节点 | 0 | false | false | `[START]`，随后是入口任务 |
| `interrupt_before` 暂停 | 当前 | true | true | 含被暂停节点的任务列表 |
| 节点内部单次 `interrupt()` | 当前（合并前的值） | true | false | 仅被中断的任务 |
| 一个 super-step 完成 | 当前 + 1 | false | false | 下一步任务 |
| `interrupt_after` 暂停 | 当前 + 1 | true | false | 暂停节点之后的任务 |

[快速上手](getting-started/quickstart.md)那张图的线程直接展示了这种形状。一次三轮运行留下五个检查点：
被播种的输入、承载入口任务的那个，以及每个 super-step 之后各一个。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "arch"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"value": 0}, config)

for snapshot in app.get_state_history(config):
    print(snapshot.metadata["source"], snapshot.next)
# loop ()
# loop ('increment',)
# loop ('increment',)
# loop ('increment',)
# input ('__start__',)
```

最新的一行排在最前。`input` 行的 `next` 里是伪任务 `START`，因此历史从第一个节点运行之前开始。四个
`loop` 行分别来自入口检查点与三个 super-step：路由函数还在循环时 `next` 指向 `increment`，而最新一行
在路由函数返回 `END` 之后为空。

```rust
// examples/checkpointing/native_demo.rs — the same history through the native API.
for snapshot in app.get_state_history("arch").unwrap() {
    println!("{:?}", snapshot.next);
}
```

值得记住的字段：`id` 是 UUID 形状的十六进制，由毫秒、序列号、步号与哈希拼成，因此 LangGraph 可以用
`bytes.fromhex(id.replace("-", ""))` 读取；`thread_id`、`step`、`values`（所有通道合成一个 JSON
对象）、`next`（`Vec<Task>`，含 `node`、可选 `input` 与可选 `resume`）、`parent_id`、
`created_at_millis`，以及暂停时独有的 `deferred_routes`、`resume_tasks`、`completed_tasks` 与
`goto_sources`。

`DeltaChannel` 是「`values` 是完整映射」的例外。不到快照步时，检查点省略该通道，把本步的写入批次记录在
`delta_writes`；快照步把值存在内部标记下，并序列化为 LangGraph 的 `_DeltaSnapshot` MessagePack ext
类型 7。读取时从最近的快照开始，重放之后每个检查点的 `delta_writes`，因此 `get_state`、
`get_state_history`、resume 与流式 `values` 块看到的都是物化后的值。

`InMemorySaver` 用 `Mutex<HashMap<thread_id, Vec<Checkpoint>>>` 按插入顺序保存：`latest` 取末尾，
`history` 返回反向列表，中毒的锁通过 `into_inner` 恢复。`InMemorySaver::new()` 保存结构化检查点、
跳过序列化；`with_serializer(Arc<dyn CheckpointSerializer>)` 改为保存 `(type, bytes)`，每次读取时
解码。原生 `SqliteSaver` 接受同一个端口（`open_with_serializer`），把类型标记与十六进制 payload 写入
`encoding` / `payload` 列，未配置 serializer 时回退到 JSON payload。

带 checkpointer 编译的图在运行时需要线程。缺少 `thread_id`、`checkpoint_ns` 或 `checkpoint_id` 时，
运行会在任何节点执行之前失败，错误为 `Checkpointer requires one or more of the following
'configurable' keys: thread_id, checkpoint_ns, checkpoint_id`。

写入方式由 `Durability` 决定，默认是 `Async`。取 `Async` 时，引擎为不驻留内存的 saver 启动一个后台
写入器，把每个检查点排队交给它，慢数据库因此不会拖住循环；`Sync` 就地写入；`Exit` 只落盘初始、中断与
终止这三类检查点。内存 saver 永远不会拿到写入器，因为它不会阻塞。

## 中断与恢复 {#interrupt-and-resume}

中断把运行停在节点边界上：检查点记录这次暂停，之后的恢复从该检查点重新进入循环。节点调用
`interrupt(payload)` 来抛出中断。

1. 第一次执行没有可用的恢复值，返回 `Err(Error::Interrupt(Interrupt { node, value: payload }))`。
   在运行中的节点之外调用 `interrupt()` 是错误（`interrupt() can only be called from inside a running
   graph node`）。
2. 执行器保留中断变体并以正在执行的节点重新标注，用**本轮合并之前**的值写一个 `interrupted = true` 的
   检查点，发出 `StreamChunk::Interrupt`，然后返回错误。
3. 调用方既可以检查 `error.interrupt()` / `Error::is_interrupt()`，也可以读状态，看到
   `interrupted == true` 且 `next == [被中断的节点]`。
4. 恢复时加载检查点、经通道应用补丁、把 `resume` 盖到每个待办任务上，并从该检查点的步号重新进入循环。
5. **被中断的节点从头重跑。** 同一个 `interrupt()` 调用这次由已安装的上下文返回恢复值而不再暂停，因此
   该节点在调用之前做过的事会发生两次。之后执行从节点的写入正常继续。

| 恢复调用 | 用途 |
|---|---|
| `resume(thread, value)` | 把值交给待办的 `interrupt()` |
| `resume_with_updates(thread, value, updates)` | 先修改通道再继续 |
| `resume_from(thread, checkpoint_id, value)` | 从更早的检查点继续 |
| `replay_from(thread, checkpoint_id)` | 从检查点重跑，不带恢复值 |
| `continue_thread(thread)` | 继续被静态钩子暂停的线程 |
| `resume_command(thread, Command::resume(value))` | 通过 `Command` 对象恢复 |

**兄弟写入与路由。** 单次中断的检查点保留被中断的任务，加上已完成兄弟的静态与条件路由种子，并把它们的
写入存为 pending writes。恢复时被中断的节点重跑、pending writes 重放、兄弟路由成为下一批任务；兄弟
节点本身不会再次执行。存在多个待办中断时，成功兄弟的值会立即合并，只保留被中断的任务。

**`paused_before`。** `interrupt_before` 暂停会以待办任务写检查点并置 `paused_before = true`。恢复时
该标志变成 `skip_interrupt_before`，恰好抑制一次钩子然后被清除，于是节点终于运行，而不是永久暂停。
`interrupt_after` 暂停不需要标志：它的检查点已经带着 superstep 之后的值与后续任务。钩子的 payload 是
`Value::Null`；只有 `interrupt()` 携带问题，这也是 `continue_thread` 用在 `interrupt()` 暂停的线程上
会重新抛出中断的原因。

## 流式输出

流块是引擎做过某件事的类型化记录；执行器在调用线程上同步把它推给 `FnMut(StreamChunk)` 接收器。

| 变体 | 时机 | payload |
|---|---|---|
| `Usage { execution }` | 每个节点、合并写入之前 | `NodeExecution`（节点、步号、耗时、用量） |
| `Updates { step, node, update }` | 每个有写入的节点，按任务顺序 | `{channel: write}` |
| `Custom { node, value }` | 每次 `custom()` / `push_custom()` | 任意 JSON |
| `Values { step, values }` | 每个 super-step 合并之后 | 完整状态对象 |
| `Checkpoint { checkpoint_id }` | 每次落盘 | 检查点 id |
| `Interrupt { node, value }` | 返回 `Error::Interrupt` 之前 | payload，静态钩子为 `null` |

一个 super-step 内的顺序是：各节点的 `Usage` / `Custom` / `Updates`（按任务顺序）→ `Values` →
`Checkpoint` → 可选的 `Interrupt`。`interrupt_before` 暂停只会给出 `Checkpoint` 与 `Interrupt`，没有
任何 updates。

枚举共十一个变体；`Message`、`Tool`、`Task`、`Debug`、`Subgraph` 覆盖转换器、工具事件、任务生命周期、
调试与嵌套图这几种情况。`Usage` 与 `Interrupt` 没有 `StreamMode`，因此模式过滤总是把它们转发。
`stream` 收集块；`stream_with` 把块交给回调并返回最终状态，中断时在交付完块*之后*返回 `Err`。

## 用量统计

每次节点执行都产生 `NodeExecution { node, step, duration_millis, attempts, cached, error, usage }`，
无论节点是否上报任何信息。

- **自动耗时。** `superstep::run_task` 在节点调用前后测量墙钟时间。
- **上报用量。** `record_usage(usage)` 与 `record_tokens(input, output)` 把记录推入线程局部上下文；
  `NodeOutput::with_usage` 把一条挂在返回值上。一次执行的全部记录由 `Usage::merge` 相加：token 与成本
  累加，model 取第一个非空值，metadata 按键合并。
- **聚合。** `RunReport` 按运行顺序保存执行记录，并提供 `usage_by_node()`、`total_usage()`、
  `total_tokens()`、`total_cost_usd()`。`CompiledGraph::run` 返回 `RunOutcome`（状态 + 报告）；
  `invoke` 丢弃报告以保持只返回状态的签名。
- **实时输出。** `StreamChunk::Usage` 在每个节点合并写入之前发出。报告不落盘，因此恢复后的运行只报它
  真正执行过的节点。

## 重试、错误路由与子图

- **重试。** `set_retry` 与 `add_node_with_retry` 挂上 `RetryPolicy`（尝试次数、初始退避、倍数、最大
  退避、jitter、可选的消息谓词）。`run_task` 循环尝试、其间按退避 sleep、累计所有尝试的用量，并记录
  尝试次数。`Error::Interrupt` 会短路重试循环。
- **错误路由。** `add_error_edge(from, handler)` 注册兜底节点。节点永久失败时，执行器记录失败、把
  `Task { node: handler, error: Some(failure) }` 排到下一 super-step，并跳过失败节点的出边。处理器通过
  `last_error()` 读取失败；处理器任务按 super-step 去重，并优先于指向同一节点的常规边。
- **子图。** `add_subgraph(name, Arc<CompiledGraph<S>>)` 把已编译的图包成普通节点：用父状态调用子图，
  比较序列化前后的状态，对变化的通道发出 `NodeOutput::replace` 写入。`replace` 绕过 reducer，父级的
  reducer 通道因此不会被追加两次。子图在编译期继承父级的 saver，其检查点命名空间为
  `<parent_ns>|<name>:<task_id>`。

## 异步适配器

`src/adapters/tokio_runtime/` 是 feature `async` 的 API 接口，复用同一套内核循环。

- **构建器。** `AsyncStateGraph` 对应同步构建器，节点是异步闭包
  `Fn(S, AsyncContext) -> impl Future<Output = Result<NodeOutput>>`。注意签名差异：按值接收状态并额外
  接收上下文，而同步图接收 `&S`。
- **super-step。** `AsyncBackend` 在有界窗口内重叠一个 super-step 的任务，而调度、合并、检查点与中断
  处理仍由 `pregel::run_loop` 统一实现，两个后端共用。
- **上下文。** Future 会交错执行，同步的线程局部上下文无法使用。`AsyncContext` 是
  `Arc<Mutex<..>>` 句柄，用于上报用量、发出 custom 值、读取 `last_error()`；`runtime` 里的自由函数在
  异步节点内同样可用，因为它们会先检查任务局部上下文。
- **持久化与 HITL。** 检查点生命周期由共享循环负责 —— 根检查点、每个 super-step 一个、以及中断检查点。
  `AsyncBackend` 只负责把构建好的检查点通过异步 saver、同步 saver 或 durability 写入器落盘。
  `BlockingSaver` 把同步 saver 卸载到小的阻塞运行时，Tokio worker 因此不会被阻塞。
- **重试与错误。** `RetryPolicy` 仍是内核类型；异步执行器在尝试之间用 `tokio::time::sleep` 等待，且
  从不重试中断。`add_error_edge` 带着 `NodeFailure` 排入处理器任务，`ctx.last_error()` 读取它。

## Python 绑定

`python` feature 后面的绑定，是引擎之上的一层薄翻译。

- **状态。** Python 使用 `JsonState`：dict 进、dict 出。`StateGraph(schema)` 把通道名映射到内核内置
  策略，`None` 表示动态 schema。
- **节点与路由。** `Py<PyAny>` 可调用对象被包进与 Rust API 相同的 `NodeFn` 与路由闭包；返回的 dict
  连同保留键 `__goto__` 与 `__usage__` 一起转换成 `NodeOutput`。
- **GIL 处理。** 已编译图的方法在引擎调用外使用 `py.detach(...)`，节点运行期间释放 GIL，并由每个节点
  各自 attach 重新获取。这避免了调用线程与 scoped superstep 线程之间的死锁。
- **中断。** `langgraph_rs.interrupt(payload)` 调用 Rust 的 `interrupt`；暂停以 `GraphInterrupt` 抛到
  Python 侧并携带 payload，`resume` 把答案喂回被重跑的节点。
- **错误与结果。** 引擎错误转成 `RuntimeError` 子类；`run` 返回状态与报告，`stream` 返回块 dict，
  状态查询返回快照 dict。

## 节点级缓存

`_internal/cache.rs` 定义 `NodeCache` 端口（`get` / `put` / `clear`）、可序列化的 `CachedOutput`
payload 与 `CachePolicy`。策略按节点挂载（`set_cache`），后端另行接入（`with_cache`）。命中时
`run_task` 直接重放 `CachedOutput`，并记录 `NodeExecution.cached = true`、`attempts = 0`；未命中则运行
节点，并把 updates、replacements、`goto`、`Send` 与合并后的用量按策略 TTL 存起来。错误与中断从不
缓存。后端包括 `InMemoryCache`、`SqliteCache`、`RedisCache`、`PostgresCache`。

## 可视化

`CompiledGraph::to_mermaid` 与 `AsyncCompiledGraph::to_mermaid` 共用一个渲染器：它接收布局视图（节点
名、边表、入口、重试、错误边、中断钩子），输出 `graph TD` 文档 —— 静态边为实线箭头，条件边经
`<node>_router_<n>{"router"}` 菱形并按 path map 标注，错误边为虚线 `on error` 箭头，节点标签附带
`retry xN`、`pause before` 或 `pause after`。

`to_dot()` 生成对应的 Graphviz 文档；`draw_png()` 调用外部 `dot`，没有安装 Graphviz 时失败。
`to_ascii()` 与 `graph_spec()` 分别覆盖终端输出与机器可读的检查。

## 持久化 Checkpointer

`Checkpointer` 端口保持很小 —— `put`、`get`、`latest`、`history`、`threads`，外加可选的管理调用 ——
于是每个适配器只需把 `Checkpoint` 翻译成自己的存储。内置适配器共用一个策略：把整个检查点编码成 JSON，
以 `(thread_id, id)` 为键存放，并为每个线程维护一份按 `step`、`created_at` 排序的索引，用于
latest/history 查询。

| 后端 | 存储形态 | 说明 |
|---|---|---|
| `sqlite` | 单表，`(thread_id, id)` 主键，为最新优先的历史建索引 | 未启用 `sqlite-bundled` 时需要系统 SQLite |
| `redis` | `langgraph_rs:checkpoint:{thread}:{id}` 下的 JSON，每线程一个有序集合索引与一个线程 id 集合 | 除非后端另行配置，条目没有 TTL |
| `postgres` | 连接时建表 | 与 SQLite 相同的排序保证 |

适配器在编译之前构造（`SqliteSaver::open`、`RedisSaver::connect`、`PostgresSaver::connect`），并通过
`CompileOptions::with_checkpointer` 传入。同步适配器在连接外持有 `Mutex`，写入时阻塞；
`AsyncPostgresSaver` 与 `AsyncRedisSaver` 是对应的原生异步实现。

## 扩展点

- **自定义 checkpointer。** 为 `Send + Sync` 的存储实现 `Checkpointer`；`latest` 必须返回最新检查点，
  `history` 最新优先，且必须保留旧检查点，因为 `resume_from` 会按 id 读取。
- **自定义通道插件。** 实现 `Plugin`，调用 `kernel.register_channel(name, factory)`，再用
  `kernel.schema([(channel, name)])` 构建 schema。
- **自定义追踪适配器。** 实现 `TraceSink`（或传入闭包），通过
  `CompileOptions::with_kernel(Kernel::builder()…build())` 挂上；它会收到每次 `NodeExecution`。
- **自定义 reducer。** `Reducer::new(|current, incoming| …)` 或 `StateSchema::reducer(name, …)`。保持纯；
  返回 `Err` 会在合并阶段让运行失败。
- **带类型状态与 `JsonState`。** `State` 提供编译期字段访问与严格 schema，能抓住拼错的通道；`JsonState`
  提供运行时形状的通道，需要 `StateGraph::with_schema` 声明非 last-value 行为。两者都必须序列化为
  JSON 对象。
- **节点。** 任意 `Fn(&S) -> Result<NodeOutput> + Send + Sync + 'static`。构建器把它存在 `Arc` 里，
  因此图可以廉价克隆；节点内部可以调用另一张已编译的图。
- **接收器与用量。** `stream_with` 接受任意 `FnMut(StreamChunk)`；`record_usage` / `record_tokens` /
  `NodeOutput::with_usage` 可对接任意计费系统。

## 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| `Checkpointer requires one or more of the following 'configurable' keys` | 用 saver 编译却在运行时没给线程 | Rust 传 `RunConfig::with_thread`，Python 传 `{"configurable": {"thread_id": …}}` |
| `Error::ConcurrentUpdate` | 同一 super-step 里两个节点写了同一个 `LastValue` 通道 | 为该通道声明 reducer |
| `Error::UnknownChannel` | 写入点了一个严格 schema 未声明的通道 | 声明该通道，或改用 `StateSchema::dynamic` |
| `Error::NonObjectState` | 状态类型序列化成列表或标量，例如 newtype 或枚举 | 改用带具名字段的结构体 |
| 节点在中断之前的副作用发生了两次 | 被暂停的节点在恢复时从头重跑 | 让节点幂等，或把副作用移到 `interrupt()` 之后 |
| `stream_with` 在块交付之后返回错误 | 运行过程中发生了中断 | 视这些块为已交付，并检查中断 payload |
| 中断之前刚发出的 custom 值不见了 | 失败任务的结果被丢弃 | 在 `interrupt()` 返回之后再发该值 |

## 已知限制与差异

> 行为差异记录在[兼容性](compatibility.md)，按语言限制、仅扩展 API、数据形态与有意取舍分类，每条都
> 经过测量。下面这些是实现层面的补充。

- **同步引擎依赖线程局部上下文。** 并行 superstep 的 worker 会继承运行上下文，但自行创建线程的用户
  代码会丢失它，因此 `interrupt()`、`custom()` 与 `current_node()` 只在执行线程上有效。异步节点改用
  `AsyncContext` 与任务局部上下文。
- **异步节点按值接收状态**，即每次执行一次克隆。
- **同步持久化 saver 写入时阻塞。** 异步图有原生异步 saver；Redis 条目默认没有 TTL。
- **子图。** `add_subgraph` 嵌入同类型的已编译图；`add_subgraph_mapped` 支持不同的状态类型、检查点
  命名空间与嵌套中断。
- **中断检查点语义。** 单次中断保留合并前的值，把兄弟的写入存为 pending writes，并只恢复被中断的任务；
  多个中断则立即提交兄弟的值。
- **JSON 状态。** 不能持有不可序列化的句柄，整数与浮点精度就是 JSON 的精度。
- **`invoke_updates` 只从补丁开始**，不从 `S::default()` 开始，因此补丁中缺失的字段必须能由 serde 提供
  默认值。
- **钩子粒度较粗，`Send` 只在节点内产生。** 只报告第一个命中的任务，payload 为 `null`；`Route` 只携带
  纯名字，因此每个任务独立的状态必须由 `NodeOutput::send` 给出。
- **检查点 id 是 UUID 形状的十六进制**（毫秒、序列、步号、哈希），`InMemorySaver` 在进程生命周期内
  保留全部检查点，不做修剪。
- **reducer 错误未包装**：以 `Error::Other` 出现，不带节点名；节点错误则包成 `Error::Node`。
- **重试与错误时机。** 退避 sleep 发生在任务线程上；每个 super-step 只路由一次失败；处理器自身的失败
  不会被自己的策略重试。
- **Python 相关。** 状态是 JSON；schema 值可以是内置策略名或 Python 可调用 reducer。每次 Python 节点
  调用都会重新获取 GIL，因此 CPU 密集的 Python 节点无法从 superstep 并行中获得超过 GIL 限制的收益。
- **用量按运行统计，不落盘。** 恢复一条线程会开始新的报告。

## 下一步

- [概览](guides/graph-api/index.md) — 把工作流建模为状态、节点与边
- [Graph API 建设清单](guides/graph-api/checklist.md) — 一张能跑的图需要的决定，做成清单
- [定义与更新状态](guides/graph-api/state.md) — 声明通道、reducer、消息与 schema 分层
