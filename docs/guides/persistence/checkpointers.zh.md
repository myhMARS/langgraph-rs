# Checkpointers

<p class="subtitle">保存、查看并恢复一个线程的状态。</p>

checkpointer 让一次运行变得可查询、可恢复、可回溯。每个产生了检查点的 super-step 都属于某个线程，
线程由 `thread_id` 寻址。checkpointer 本身是一个端口 —— `put`、`get`、`latest`、`history`、
`prune_thread`、`delete_thread`、`copy_thread` —— 带四套由 feature 开关的实现。

## 检查点里有什么

检查点是把一个 super-step 记录成文档：通道值、仍待执行的任务、把它与父检查点关联起来的元数据，以及
每个任务产生的写入。

<figure class="dg">
--8<-- "snippets/diagrams/cp-anatomy.zh.svg"
<figcaption><strong>图 1。</strong>一个检查点记录合并后的值、待执行任务、步骤元数据与写入；<code>parent_id</code> 把这些文档串成一条链。</figcaption>
</figure>

左侧四部分是"检查点足以恢复一次运行"的原因。`values` 是合并之后的状态，`next` 是下一个 super-step
会执行的工作，`metadata` 带 `step`、`source` 与 `parents`，`writes` 记录产生该检查点的那一步里每个任务
写入了什么。Rust 结构体另外保存引擎需要的记账：每个通道的版本、每个节点已见过的版本、中断之后需要重放的
待处理写入，以及延后执行的任务。

`source` 说明这一行为什么存在：`input` 是播种的状态，`loop` 是一个 super-step，`update` 是一次状态编辑。
`step` 统计 super-step 个数，输入检查点从 `-1` 开始。

## 线程

每次持久化运行都属于一个线程。同一个 id 继续该线程；新 id 开一条新链，store 仍然共享。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "t1"}}
compiled.invoke({"value": 0}, config)
compiled.invoke({"value": 100}, config)       # 继续同一线程：步数继续增长

steps = [row.metadata["step"] for row in compiled.get_state_history(config)]
print(steps)                                   # [4, 3, 2, 1, 0, -1]
```

两次调用留下六行：第一次运行三行（输入、步骤、最终），第二次三行。第二次调用从 step 2 开始，所以最新的
一步是 `4` 而不是 `1`。

带 checkpointer 编译的图在运行时必须有线程。缺少线程时引擎抛出
`ValueError: Checkpointer requires one or more of the following 'configurable' keys: thread_id,
checkpoint_ns, checkpoint_id`，而不是把写入悄悄丢掉。

## 读取状态

`get_state` 把最新的检查点作为 `StateSnapshot` 返回：状态值、待执行节点、步骤元数据、检查点 id、任务与
中断。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())

config = {"configurable": {"thread_id": "read"}}
compiled.invoke({"value": 0}, config)

snapshot = compiled.get_state(config)
print(snapshot.values)                  # {'value': 1}
print(snapshot.next)                    # ()  —— 没有待执行任务
print(snapshot.metadata["step"])        # 1
print(snapshot.metadata["source"])      # loop
print(snapshot.config["configurable"]["checkpoint_id"])
print(snapshot.tasks)                   # ()  —— 没有待执行任务记录
print(snapshot.interrupts)              # ()  —— 运行没有暂停
```

暂停之后最有用的字段是 `snapshot.next`：它列出下一次调用会执行的节点。`snapshot.tasks` 列出这些任务的
记录，包括中断之前已完成的兄弟节点。`snapshot.interrupts` 保存 `Interrupt` 载荷；静态的
`interrupt_before` 断点会把 `snapshot.interrupted` 置真，但该元组保持为空。

从未运行过的线程没有检查点，Python 侧返回空快照而不是报错：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())

snapshot = app.get_state({"configurable": {"thread_id": "never-used"}})
print(snapshot.values, snapshot.next)      # {} ()
```

## 历史与分页

`get_state_history` 沿 `parent_id` 遍历整条链，按最新在前的顺序返回每一行。`limit` 限制页大小，
`before` 从指定检查点 id 之下开始，避免一次性物化整条长线程。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "page"}}
app.invoke({"value": 0}, config)

page = list(app.get_state_history(config, limit=2))
print([row.metadata["step"] for row in page])                 # [1, 0]

older = list(app.get_state_history(
    config, before=page[-1].config["configurable"]["checkpoint_id"]
))
print([row.metadata["step"] for row in older])               # [-1]
```

`before` 是排他的：它指的那一行不会出现在结果里。完整的时间线 —— 重放、分叉、查看分支 —— 见
[时间旅行](../time-travel.md)。

## 编辑状态

`update_state` 写一个新的检查点，而不是继续运行。它接收状态值与可选的 `as_node`，后者指明"是哪个节点产生
了这次写入"，因而决定接下来调度哪些边。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "edit"}}
compiled.invoke({"value": 0}, config)

compiled.update_state(config, {"value": 42}, as_node="inc")
snapshot = compiled.get_state(config)
print(snapshot.values, snapshot.metadata["source"])   # {'value': 42} update
```

这次编辑追加一个 `source="update"` 的检查点，更早的检查点留在历史里。不传 `as_node` 时引擎从上一步推断
写入者；在已结束的线程上，新检查点的 `next` 为空。

## 持久化强度：崩溃后还剩什么

持久化强度决定一次运行写多少检查点，因而决定崩溃会丢失什么。

| 取值 | 写入 | 硬崩溃会丢 | 什么时候选 |
|---|---|---|---|
| `"sync"` | 每个 super-step 之后 | 正在执行的那一步 | 必须能从最新一步恢复 |
| `"async"` | 按 super-step 顺序排入一个后台写入线程；运行结束或暂停时冲刷队列 | 仍在队列里的步骤 | 写入延迟比最新一步更重要 |
| `"exit"` | 输入、中断、最终三种检查点 | 它们之间的一切 | 线程是运行日志，不是游标 |

`"async"` 是引擎默认值。后台写入线程是为可能阻塞的 saver 准备的 —— 内存 saver 直接原地写入，短运行不会
为队列付出代价。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)
compiled = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "durable"}}

print(compiled.invoke({"value": 0}, config, durability="sync"))   # {'value': 1}
print(len(list(compiled.get_state_history(config))))              # 3：输入、步骤、最终
```

同一次运行改用 `durability="exit"` 时只剩一行。进程生命周期是另一个维度：内存 saver 在进程退出时丢掉所有
线程，文件或服务端 saver 则保留。

## 选择 saver

四种 saver 的区别在于行存在哪里，以及由哪个 cargo feature 编译进来。

<figure class="dg">
--8<-- "snippets/diagrams/cp-savers.zh.svg"
<figcaption><strong>图 2。</strong><code>InMemorySaver</code> 始终可用；SQLite、Redis、Postgres 三种 saver、它们的异步孪生与 msgpack 编解码由 feature 开关控制。</figcaption>
</figure>

| Saver | 存储位置 | Feature | 什么时候选 |
|---|---|---|---|
| `InMemorySaver` | 进程内存 | 无 | 测试、notebook 与单进程演示 |
| `SqliteSaver` | 单个文件 | `sqlite`（`sqlite-bundled` 静态链接库） | 单机、重启后仍要保留、不想跑服务 |
| `RedisSaver` | Redis | `redis` | 多进程共享线程且在意延迟 |
| `PostgresSaver` | Postgres 表 | `postgres` | 多进程共享线程且希望用 SQL 查看 |

```python
import tempfile, os
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

with tempfile.TemporaryDirectory() as folder:
    saver = lg.SqliteSaver(os.path.join(folder, "threads.sqlite"))
    app = graph.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "file"}}
    app.invoke({"value": 0}, config)
    print(app.get_state(config).values)     # {'value': 1}
    saver.close()
```

`SqliteSaver.in_memory()` 打开一个私有的内存数据库，`SqliteSaver.from_conn_string(path)` 是构造器的
LangGraph 写法。启用 `async` feature 后，各 saver 多出一个 `AsyncCheckpointer` 孪生
（`AsyncInMemorySaver`、`AsyncSqliteSaver`，以及原生异步的 Redis 与 Postgres saver），另有
`BlockingSaver`：它把阻塞 saver 放到一个双线程运行时上执行，供异步图使用。

## 与 LangGraph 互通

- `export_checkpoint(thread)` 返回一个 JSON 文档，含 `checkpoint`、`config`、`metadata`、
  `parent_config`、`pending_writes` 与 `deferred`；
- `import_checkpoint(thread, document)` 把该文档写回成一个线程；
- 启用 `msgpack` feature 后，`export_checkpoint_msgpack` 与 `import_checkpoint_msgpack` 产出并读取
  LangGraph 的字节编码；
- `LangGraphSqliteReader` 读取 LangGraph 自己的表并重建待执行任务与中断，因此被中断的 LangGraph 线程可以
  导入后恢复；`LangGraphSqliteSaver` 按 LangGraph 的表结构写入。

转换发生在 JSON 层。模块文档提醒：与 LangGraph 自带 msgpack 序列化器的数据库级互操作并不保证，因此线程
以文档形式搬运，而不是共享同一张表。

## Rust 侧

Rust API 保留同样的检查点，但 `invoke` 接收完整状态，`get_state` 返回 `Option<StateSnapshot>`，所以继续
一个线程要先读回最新状态。

```rust
// 摘自 examples/checkpointing/native_demo.rs
use std::sync::Arc;

use langgraph_rs::{InMemorySaver, NodeOutput, RunConfig, START, StateGraph};
use serde_json::{Value, json};

fn build() -> langgraph_rs::CompiledGraph<langgraph_rs::JsonState> {
    use langgraph_rs::{CompileOptions, JsonState, StateSchema};
    StateGraph::<JsonState>::with_schema(
        StateSchema::dynamic().with_reducer("log", langgraph_rs::reducers::append()),
    )
    .add_node("increment", |state: &JsonState| {
        let count: i64 = state.get_as("count").unwrap_or_default();
        Ok(NodeOutput::new()
            .set("count", count + 1)
            .set("log", json!([format!("count={}", count + 1)])))
    })
    .add_edge(START, "increment")
    .set_finish_point("increment")
    .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
    .expect("graph compiles")
}
```

读取、编辑与分页的写法与 Python 调用一致，只是线程以字符串传入：

```rust
// 摘自 examples/checkpointing/native_demo.rs
let config = RunConfig::new().with_thread(thread);
let input = graph
    .get_state(thread)
    .expect("state reads")
    .map(|snapshot| snapshot.values)
    .unwrap_or_default();
graph
    .update_state(thread, [("count", json!(42))], None)
    .expect("state updates");
let history = graph.get_state_history(thread).expect("history reads");
```

`update_state` 的 `as_node` 类型是 `Option<&str>`；传 `None` 时推断写入者，与 Python 的默认行为一致。线程
管理由同一张编译图提供：`threads`、`prune_thread`、`delete_thread` 与 `copy_thread`。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 运行抛出 `'configurable' keys` 错误 | 挂了 checkpointer 但运行没有线程 | 传 `thread_id`（或命名空间、检查点 id） |
| 暂停后 `snapshot.next` 是 `()` | 暂停来自最后一个节点上的静态断点 | 读 `snapshot.interrupted`，用新的调用继续 |
| 历史里缺最新一步 | `durability="async"` 还有排队的行 | 让运行结束或暂停后再读历史 |
| 每次重启都从头开始 | 长驻服务用了 `InMemorySaver` | 换成文件或服务端 saver |
| `update_state` 调度出意外的任务 | `as_node` 指名的节点其出边与这次编辑不匹配 | 指名真正应拥有该写入的节点，或传 `None` |
| 两个进程看到的线程不同 | 各自建了 `InMemorySaver` | 共享同一个 saver 实例或同一后端 |
| 恢复后又重跑了已完成的节点 | 检查点早于该节点的写入 | 从最新检查点恢复，而不是更早的 id |

## 下一步

- [Stores](stores.md) — 带命名空间与搜索的跨线程键值记忆
- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
- [时间旅行](../time-travel.md) — 查看线程历史、从检查点重放，或分叉
