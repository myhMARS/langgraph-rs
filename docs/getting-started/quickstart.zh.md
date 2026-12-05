# 快速上手

<p class="subtitle">做一个循环到目标值的计数器图。</p>

快速上手只用一张图，从零开始，按 API 期望的顺序搭建：先状态，再节点，然后决定下一步跑谁的边，最后
编译并运行。本页把同一张计数器图写两遍 —— 一遍用 Rust crate，一遍用 Python 绑定 —— 并且每一步都给出
实际输出。

两份最终程序都很短：一个状态、一个节点和一个路由函数。其余内容都在解释这几行为什么这样写。

## 要构建的图

这张图只有一个通道、一个节点，并用一个路由函数决定何时停下。这是仍然能覆盖状态、写入、条件边与两个
哨兵的最小形状。

<figure class="dg">
--8<-- "snippets/diagrams/quickstart-first-graph.zh.svg"
<figcaption><strong>图 1。</strong><code>START</code> 进入 <code>increment</code>，路由函数要么把它送回该节点，要么在 <code>END</code> 结束这次运行。</figcaption>
</figure>

图里有三样东西会动，每一件都是一份独立声明。`START` 是哨兵而不是节点：从它出发的边标记入口。
`increment` 是唯一的节点，只做一件事 —— 把 `value` 通道加一。路由函数同样不是节点：它在每一轮合并
之后读取状态，返回下一个节点的名字，或者返回 `END`。循环的寿命完全取决于路由函数还愿不愿意返回
`increment`。

| 组成部分 | Python | Rust | 作用 |
|---|---|---|---|
| 状态 | `StateGraph({...})` | 一个 `State` 实现 | 一个 `value` 通道，按最后写入合并 |
| 节点 | `add_node` | `add_node` | 返回 `value = value + 1` 这次写入 |
| 入口 | `add_edge(START, …)` | `set_entry_point` | 指定第一个运行的节点 |
| 路由 | `add_conditional_edges` | `add_conditional_edges` | 读 `value`，返回 `increment` 或 `END` |

## 准备工作

两条路径都需要 Rust 1.85 及以上（edition 2024）与 C 工具链。Python 路径还需要 Python 3.12 及以上，
并安装 `langchain-core`；完整的要求清单与 feature 矩阵见[安装](installation.md)。

Rust 程序加上本 crate 与 `serde`：

```toml
[dependencies]
langgraph-rs = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

Python 会话导入组装好的包，它是扩展的 release 构建加上 shim：

```powershell
cargo build --release --features "python python-async"
python python/build_package.py --release
$env:PYTHONPATH = "<repo>\target\python"
```

需要 SQLite、Redis、Postgres 或 MessagePack 编解码的程序，按[安装](installation.md)里的同一组命令
把后端 feature 一并开启。

!!! note "Python 那一栏需要组装好的包"

    应当导入的是 `target/python`，而不是 `python/`。源码树里只有 shim、没有扩展，导入会失败并指出
    缺少的原生模块。

## 选择一条路径

下面两栏是同一张图，不是两个变体。按交付目标选择要读的那一栏，两边的输出块完全一致。

| 程序形态 | 看哪一栏 | 原因 |
|---|---|---|
| Rust 二进制、服务或库 | Rust 片段 | 直接链接引擎，链路上没有解释器 |
| Python agent、脚本或 notebook | Python 片段 | 绑定通过 PyO3 暴露同一套图 API |
| 已有的 LangGraph 程序 | Python 片段 | 图对象相同，只有 import 行要改 |

## 1. 声明状态与一个节点

状态先声明，因为节点要往里写。Python 里的状态是「通道名 → 合并策略」的映射；`last_value` 保留最新
写入，并拒绝同一 super-step 内的第二次写入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 1}
```

Rust 里同一个状态是一个结构体，由 `State::schema` 声明通道；节点是返回 `NodeOutput` 的闭包 —— 返回的
是写入，而不是被修改的状态：

```rust
// examples/quickstart/docs_snippet.rs — the state type and its schema.
#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}
```

```rust
// examples/checkpointing/native_demo.rs — one node, an edge from START, and a finish point.
let graph = StateGraph::<Counter>::new()
    .add_node("increment", |state: &Counter| {
        Ok(NodeOutput::new().set("value", state.value + 1))
    })
    .add_edge(START, "increment")
    .set_finish_point("increment");
```

构建器链在被编译之前不会执行；第 3 步才挂上 saver 并编译它。第 1 步的输出是 `{'value': 1}`，因为这次
运行只有一轮：`START` 调度 `increment`，节点写入 `1`，指向 `END` 的边让后续没有任何任务。

## 2. 路由回该节点

循环就是一条往回指的边，条件边是写循环的安全方式：路由函数读取合并后的状态再做决定。把指向 `END`
的边换成路由，让它在 `value` 小于三时返回 `increment`。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"value": 0}))          # {'value': 3}
```

```rust
// examples/quickstart/docs_snippet.rs — the same router, written as Route::node / Route::end.
let graph = StateGraph::<Counter>::new()
    .add_node("increment", |state: &Counter| {
        Ok(NodeOutput::new().set("value", state.value + 1))
    })
    .set_entry_point("increment")
    .add_conditional_edges("increment", |state: &Counter| {
        Ok(if state.value < 3 {
            Route::node("increment")
        } else {
            Route::end()
        })
    });
```

让循环终止的是两个细节。路由函数在写入**合并之后**才运行，所以第三轮看到的是 `3` 并返回 `END`；
`Route::end()` 是空路由，不调度任何任务。输出从 `{'value': 1}` 变成 `{'value': 3}` —— 同一个节点跑了
三次，分布在三个 super-step 里。

## 3. 把运行持久化到线程

checkpointer 把一次运行变成可恢复的线程：每个 super-step 都落盘，线程 id 决定读写哪一条历史。编译时
传入 `InMemorySaver`，`get_state` 与 `resume` 才有意义。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "counter"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"value": 0}, config))          # {'value': 3}
```

```rust
// examples/checkpointing/native_demo.rs — compile_with takes the saver, the run config takes the thread.
let app = graph
    .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
    .unwrap();

let output = app
    .invoke(&Counter::default(), &RunConfig::new().with_thread("counter"))
    .unwrap();
```

Rust 里第 2 步的链以 `compile_with` 结尾而不是 `compile`，线程通过 `RunConfig` 传递，而不是 Python 那
种 `config` dict。

输出仍然是 `{'value': 3}` —— saver 只是记录这次运行，不改变它。区别出现在下一步：线程现在带上了历史，
历史末端的快照同时携带合并后的状态与仍在排队的任务。

## 4. 读取检查点历史

快照是某个检查点上线程的状态：合并后的值、仍在排队的任务，以及步号。历史则是该线程的全部快照，最新的
排在最前面。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "counter"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"value": 0}, config)

snapshot = app.get_state(config)
print(snapshot.values)        # {'value': 3}
print(snapshot.next)          # ()
print([row.metadata["step"] for row in app.get_state_history(config)])   # [3, 2, 1, 0, -1]
```

```rust
// examples/checkpointing/native_demo.rs — the latest snapshot, then the whole history.
let latest = app.get_state("counter").unwrap().unwrap();
assert_eq!(latest.values.value, 3);

for snapshot in app.get_state_history("counter").unwrap() {
    println!("step {}: value {}", snapshot.step, snapshot.values.value);
}
```

`next` 为空说明没有待办任务，线程已经结束；`get_state` 返回的是最新快照，历史从它一路回溯到被播种的
输入。三轮运行出现五个快照：输入在第一个节点之前落盘一次，入口任务单独一个，之后每一轮结束时各落盘一次。

## 每一轮发生了什么

一次调用先用输入播种通道，然后重复一个 super-step，直到路由函数不再调度任务。这张图的每一轮都走同样
的阶段，只有值在变。

<figure class="dg">
--8<-- "snippets/diagrams/quickstart-run-trace.zh.svg"
<figcaption><strong>图 2。</strong>一次调用、三个 super-step：每一轮运行一次 <code>increment</code> 并按它写入的值路由，第三轮不再调度任务。</figcaption>
</figure>

| 轮次 | 节点写入 | 路由函数读到 | 下一步调度 |
|---|---|---|---|
| 1 | `value = 1` | `1 < 3` | `increment` |
| 2 | `value = 2` | `2 < 3` | `increment` |
| 3 | `value = 3` | `3 < 3` 不成立 | 没有任务，运行结束 |

流式输出把同样的结构一块一块地交出来：`stream_mode="updates"` 在产出该写入的 super-step 结束时，
发出这个节点的写入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
for chunk in app.stream({"value": 0}, stream_mode="updates"):
    print(chunk)
# {'increment': {'value': 1}}
# {'increment': {'value': 2}}
# {'increment': {'value': 3}}
```

super-step 既是递归上限的计数单位，也是检查点的记录单位，还是中断的暂停单位。十个节点的环跑五圈，
因此每一圈只算一步，而不是五十步；某一轮内部各阶段的完整说明见[架构](../architecture.md)。

## 完整程序

Python 一栏，拼成一个文件：

```python title="Python"
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"value": 0}))
# {'value': 3}
```

Rust 一栏就是 `examples/quickstart/docs_snippet.rs`，逐字引入。它是声明过的 `[[example]]` 目标，
因此本页不会与能编译的代码脱节：

```rust title="examples/quickstart/docs_snippet.rs"
--8<-- "examples/quickstart/docs_snippet.rs"
```

```bash
cargo run --example docs_quickstart
# {"value": 3}
```

把已有的 LangGraph 程序迁移过来，只需要改 import：

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## 常见问题

| 现象 | 原因 | 处理 |
|---|---|---|
| 循环不结束 | 路由函数总是返回节点名 | 补上终止分支，或用 `recursion_limit` 尽早失败 |
| Python 报 `InvalidUpdateError`，Rust 报 `Error::ConcurrentUpdate` | 同一个 super-step 内两次写同一个 `last_value` 通道 | 给该通道声明 reducer，而不是 `last_value` |
| 第一轮看到输入，后面几轮看不到 | 路由函数读的是输入而不是合并后的状态 | 改为按节点写入的通道路由 |
| 输出是 `{'value': 1}` 而不是 `{'value': 3}` | 条件边被换成了指向 `END` 的边 | 保留从该节点出发的一条条件边 |
| `invoke` 之后 `next` 不为空 | 运行因中断暂停，或路由函数仍调度了任务 | 检查 `snapshot.tasks` 与中断 payload |
| `graph.get_state` 返回 `None` | 编译时没有 checkpointer | 用 `checkpointer=InMemorySaver()` 编译，并传入线程 id |

## 下一步

- [架构](../architecture.md) — 模块地图、superstep 算法与检查点模型
- [概览](../guides/graph-api/index.md) — 把工作流建模为状态、节点与边
- [Graph API 建设清单](../guides/graph-api/checklist.md) — 一张能跑的图需要的决定，做成清单
