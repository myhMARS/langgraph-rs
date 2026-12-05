# 测试

<p class="subtitle">测试节点、整图、检查点、中断与失败。</p>

图就是普通代码：节点是函数，对确定性的图而言 `invoke` 是确定性的，检查点跑在内存里。因此图的大部分内容
不需要服务器、模型或文件就能测试，而便宜的层级能抓住大多数错误。

## 值得测试的三个层级

图可以在三个层级上测试，越便宜的层级越先回本。

<figure class="dg">
--8<-- "snippets/diagrams/test-levels.zh.svg"
<figcaption><strong>图 1。</strong>图测试的三个层级：从当作普通函数调用的节点，到通过检查点驱动的暂停线程，各自附带其成本。</figcaption>
</figure>

节点测试不需要图，失败时给出节点自身的回溯。整图测试需要接线，用来证明边确实到达了正确的位置。线程测试需要
saver 与 thread id，是唯一能验证暂停、恢复与历史读取的层级。三者不能互相替代：节点测试看不到缺失的入口，整图
测试看不到恢复过程。

## 节点就是函数

节点接收状态，返回它要修改的通道。直接调用即可，不牵涉其他东西。

```python
def increment(state):
    return {"count": state["count"] + 1}


assert increment({"count": 1}) == {"count": 2}
assert increment({"count": 0}) == {"count": 1}
```

Rust 里的同一个测试构造状态结构体并调用闭包体，这也是示例把节点函数写得小而少做 I/O 的原因。

## 整图端到端

`invoke` 从入口跑到结束并返回最终状态。相同输入的两次调用产生相同输出，第二次调用从同一个位置开始。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"count": 0}))      # {'count': 1}
print(app.invoke({"count": 0}))      # {'count': 1}
```

两个性质让它成为独立的测试层级：入口与每条边都被执行，返回的是合并后的状态而不是某个节点的返回值，因此通道
reducer 也被覆盖到。

## 暂停的线程

`InMemorySaver` 把线程留在内存里，测试因此可以暂停、检查、恢复，而不用碰磁盘。给每个测试单独的 thread id，
saver 就无法在测试之间泄漏状态。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-approval"}}

paused = app.invoke({"answer": None}, config)
assert paused["__interrupt__"][0].value == "approve?"
assert app.invoke(lg.Command(resume="yes"), config)["answer"] == "yes"
```

三个断言覆盖暂停、载荷与恢复。同样风格的第二个测试断言历史：一个输入检查点，加上每个 super-step 一个检查点，
单节点图因此是三个。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-history"}}
app.invoke({"count": 0}, config)

rows = list(app.get_state_history(config))
print(len(rows))                       # 3
print(rows[-1].metadata["source"])     # input
```

## 失败也是契约

错误属于 API 的一部分，因此要断言它的类型；消息稳定时，也断言消息文本。

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"n": 0})
except InvalidUpdateError as error:
    print("two writers, no reducer:", str(error)[:30])
```

在 Python 中，抛错的节点会让 `invoke` 抛出节点自身的异常，而失败任务被记录在检查点上；因此第一个断言接住之后，
第二个断言可以读取 `get_state(config).tasks[0].error`。

## 运行测试套件

| 内容 | 命令 |
|---|---|
| Python 套件 | `python -m unittest discover -s python/tests` |
| 单个 Python 模块 | `python -m unittest discover -s python/tests -p "test_errors.py"` |
| Rust 核心测试 | `cargo test --all-targets` |
| 文档测试 | `cargo test --doc` |
| 异步测试 | `cargo test --all-targets --features async` |
| 持久化测试 | `cargo test --all-targets --features "async sqlite redis postgres msgpack"` |

Python 套件导入的是组装好的包，因此 `PYTHONPATH` 要先指向 `target/python`：

```python
import os
import sys

sys.path.insert(0, os.path.join("target", "python"))

import langgraph_rs as lg       # noqa: E402

print(lg.__name__, lg.START, lg.END)
```

CI 把同样的命令拆成独立作业：`fmt + clippy`、`tests (core)`、`tests (async)`、`tests (persistence)`、
`python bindings`、在 Python 3.12 与 3.14 上跑的 wheel 作业，以及一个文档作业。持久化作业会启动 Redis 与
Postgres 服务容器，并通过 `REDIS_URL` 与 `POSTGRES_URL` 传入地址。

## 写出确定性的测试

节点确定，图就确定。三种替换可以去掉常见的漂移来源。

- 把模型调用换成返回固定消息的函数。
- 把工具换成普通函数；`ToolNode` 接受任何签名一致的 callable。
- 用 `interrupt()` 代替 sleep，暂停发生在已知位置，而不是某个墙钟延迟之后。

```python
import langgraph_rs as lg


def reply(text):
    def model(state):
        return {"messages": [{"role": "assistant", "content": text}]}

    return model


graph = lg.StateGraph({"messages": "messages"})
graph.add_node("model", reply("fixed reply"))
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile()
assert app.invoke({"messages": []})["messages"][0].content == "fixed reply"
assert app.invoke({"messages": []})["messages"][0].content == "fixed reply"
```

Rust 测试形状相同，就是普通的 `#[test]` 函数；异步测试需要 `async` 特性。下面的片段取自 `tests/timeout.rs`，
它断言错误文本而不是内部标志。

```rust
// Verbatim from tests/timeout.rs (requires the `async` feature).
#![cfg(feature = "async")]

use langgraph_rs::tokio_runtime::AsyncStateGraph;
use langgraph_rs::{NodeOutput, RunConfig, State, StateSchema, TimeoutPolicy};
use std::time::Duration;

#[derive(Clone, Default, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct TState {
    value: i64,
}
impl State for TState {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

#[tokio::test]
async fn async_timeout_fires() {
    let graph = AsyncStateGraph::<TState>::new()
        .add_node_with_timeout(
            "slow",
            TimeoutPolicy::new().with_run_timeout(Duration::from_millis(10)),
            |_state: TState, _ctx| async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(NodeOutput::new().set("value", 1))
            },
        )
        .set_entry_point("slow")
        .set_finish_point("slow")
        .compile()
        .unwrap();
    let error = graph
        .run(&TState::default(), &RunConfig::new())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
}
```

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 多个测试共用一个 thread id | 后一个测试接着前一个的暂停继续 | 每个测试用新的 `thread_id` |
| 断言整个状态字典 | 新增一个通道就让所有测试失败 | 只断言该测试负责的通道 |
| 用 sleep 代替暂停 | 测试又慢又不稳定 | 使用 `interrupt()` |
| 在单元测试里调用真实模型 | 成本、延迟与不确定性 | 注入返回固定文本的函数 |
| 只测正常路径 | 失败契约没有被覆盖 | 断言异常类型与检查点记录 |
| 忘了 checkpointer | `next` 与历史都是空的 | 测试中编译时配 `InMemorySaver()` |

## 下一步

- [本地运行一个服务](local-server.md) — 在没有内置服务器的情况下用 HTTP 暴露编译后的图
- [部署](deployment.md) — 构建并分发原生扩展
- [可观测性](observability.md) — 流模式、检查点历史与 Rust 侧的逐节点记录
