# 快速上手

<p class="subtitle">做一个循环到目标值的计数器图。</p>

做一个计数器图：循环到目标值为止，两种语言各一份。后面的页面都建立在这个例子上。

## 我们要构建的图

四步、一个节点、每边一条连线：这是仍然能体现状态、节点以及入口/出口哨兵的最小图。

```mermaid
flowchart LR
    start(["START"]) --> add["加一<br/>state.value + 1"]
    add --> finish(["END"])
```

下面的小节将逐步把它搭起来。

## 前置条件

- Rust 1.85+（edition 2024）；Python 绑定需要 Python 3.9+。
- C 工具链（Windows 用 MSVC，Linux 用 `build-essential`，macOS 用 Xcode CLT）。

## 准备依赖

```bash
cargo add langgraph-rs serde --features serde/derive
cargo add serde_json
```

!!! note "Python 绑定要先构建 release 版"

    扩展以 **release** 模式构建，再组装成可导入的包（细节见[安装](installation.md)）。

```powershell
cargo build --release --features "python python-async sqlite redis msgpack"
python python/build_package.py --release
$env:PYTHONPATH = "<repo>\target\python"
```

下面的编号步骤拼成同一个文件：每个代码块只是它的一段，完整程序在最后。

## 1. 定义状态

状态是一组通道。`last_value` 保留最新写入，`append` 累积。

```python { .docs-fragment }
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value", "steps": "append"})
```

Rust 里同一个状态是一个带类型的结构体，由 `State::schema` 声明通道：

```rust { .docs-fragment }
use langgraph_rs::{State, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Counter {
    count: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("count")
    }
}
```

## 2. 添加节点

节点读取状态、返回**写入**，而不是修改后的状态。

```python { .docs-fragment }
graph.add_node("increment", lambda state: {
    "count": state["count"] + 1,
    "steps": [f"count={state['count'] + 1}"],
})
```

```rust { .docs-fragment }
.add_node("increment", |state: &Counter| {
    Ok(NodeOutput::new().set("count", state.count + 1))
})
```

## 3. 连边

节点就是普通可调用对象，不需要装饰器。

```python { .docs-fragment }
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["count"] < 3 else lg.END
)
```

```rust { .docs-fragment }
.set_entry_point("increment")
.add_conditional_edges("increment", |state: &Counter| {
    Ok(if state.count < 3 { Route::node("increment") } else { Route::end() })
})
```

## 4. 编译并运行

```python { .docs-fragment }
app = graph.compile()
print(app.invoke({"count": 0, "steps": []}))
# {'count': 3, 'steps': ['count=1', 'count=2', 'count=3']}
```

## 5. 加上检查点

没有检查点的图是无状态的：不落盘，`interrupt()` 也没有可恢复的位置。

```python { .docs-fragment }
config = {"configurable": {"thread_id": "demo"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"count": 0, "steps": []}, config)
print([row.metadata["step"] for row in app.get_state_history(config)])
```

## 完整代码

```python title="Python"
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value", "steps": "append"})
graph.add_node("increment", lambda state: {
    "count": state["count"] + 1,
    "steps": [f"count={state['count'] + 1}"],
})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["count"] < 3 else lg.END
)

app = graph.compile()
print(app.invoke({"count": 0, "steps": []}))
# {'count': 3, 'steps': ['count=1', 'count=2', 'count=3']}
```

```rust title="examples/quickstart/docs_snippet.rs"
--8<-- "examples/quickstart/docs_snippet.rs"
```

把已有的 LangGraph 程序迁移过来，只需要改 import：

```diff
- from langgraph.graph import StateGraph, START, END
- from langgraph.checkpoint.memory import InMemorySaver
+ from langgraph_rs.graph import StateGraph, START, END
+ from langgraph_rs.checkpoint.memory import InMemorySaver
```

## 引擎做了什么

1. `invoke` 把输入经通道的 reducer 写入，生成第一个 superstep；
2. `increment` 执行，返回**写入**（`{"count": 1, ...}`），引擎把它合并进通道；
3. 合并之后才计算条件边，值没到 3 就路由回 `increment`；
4. 没有待执行任务时运行结束，返回最终状态。

"一批节点执行完到下一批开始"之间就是一个 **superstep** —— 检查点、流式输出、中断都以它为粒度。
完整流程见[架构](../architecture.md)。

## 下一步

- [持久化](../guides/persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](../guides/persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](../guides/persistence/stores.md) — 带命名空间与搜索的跨线程键值记忆
