# 协作式停止

<p class="subtitle">在 super-step 边界停手，保留已完成的工作。</p>

节点会跑到结束：阻塞式引擎无法打断一个已经在执行的闭包。因此停手是**协作式**的。引擎在 super-step 之间
读取控制句柄，让已经开始的那一步跑完，然后返回一个部分结果，其 `next` 字段列出从未开始的任务。

## 停手在哪里被观察到

控制句柄在每个 super-step 只被读取一次，就在引擎准备调度下一步的时刻。这一次检查就是全部机制。

<figure class="dg">
--8<-- "snippets/diagrams/stop-boundary.zh.svg"
<figcaption><strong>图 1。</strong>停手请求在 super-step 之间被看到：正在执行的那一步跑完、写入合并、检查点写入磁盘，运行带着指向未开始工作的 <code>next</code> 返回。</figcaption>
</figure>

从左往右读这张图：已经在执行的 step 不会被打扰，请求在循环的下一次轮转才被看到。结果不是失败的节点 ——
没有东西重试它，也没有 `error_handler` 看到它 —— 而是一个可以与真实失败区分的独立错误。由于检查点在运行
返回之前写入，线程留在一个可描述的状态：`values` 保存全部已完成的内容，`next` 保存被跳过的任务。

## drain 与 abort

两种请求共享同一个边界检查。**drain** 保留已经跑完的那个 super-step；**abort** 丢弃进行中的 super-step。

<figure class="dg">
--8<-- "snippets/diagrams/stop-drain-vs-abort.zh.svg"
<figcaption><strong>图 2。</strong>两种停手方式及其留下的结果：drain 提交已完成的那一步并报出 <code>Error::Drained</code>，abort 丢弃正在执行的那一步。</figcaption>
</figure>

区别体现在错误文本上。drain 以 `Graph drained: <reason>` 结束运行，在 Python 中映射为 `GraphDrained`，原因
挂在异常上。abort 在边界被看到时以 `run aborted by RunControl` 结束；如果在某一步完成之后才被看到，则以
`the run was aborted; the current superstep was discarded` 结束 —— 后一种形式表示引擎拒绝写入那一步的
检查点。

在 Rust 中同一个句柄同时提供两者：`RunControl::request_drain(reason)` 与 `RunControl::abort()`。
`request_drain` 记录它收到的第一个原因，同时设置 abort 标志，而原因本身正是让引擎保留已完成步骤、而不是丢弃
它的依据。

## 请求停手

drain 可以从任意线程发起，因此可以放在信号处理、关停钩子或 HTTP 端点里。

```python
import threading

import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

started = threading.Event()

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: (started.set(), {"value": 1})[1])
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stop"}}
control = lg.RunControl()


def run():
    try:
        app.invoke({"value": 0}, config, control=control)
    except GraphDrained as exc:
        print("drained:", exc.reason)          # drained: user stop


thread = threading.Thread(target=run)
thread.start()
started.wait()                                 # 节点 "a" 正在执行
control.request_drain("user stop")
thread.join()

snapshot = app.get_state(config)
print(snapshot.values)                         # {'value': 1}
print(snapshot.next)                           # ('b',)
print(app.invoke(None, config))                # {'value': 2}
```

事件让测试变得确定：请求在 `a` 执行期间发出，`a` 之后的那个边界就是引擎看到它的位置。`a` 的写入被提交，
`b` 从未执行，线程用一个普通的 `invoke(None, config)` 从 `next` 继续。

Rust 句柄的行为相同，`RunConfig::with_control` 把它挂到一次运行上。

```rust
// Compiled and run against this crate; prints "Graph drained: user stop".
use std::thread;
use std::time::Duration;

use langgraph_rs::{NodeOutput, RunConfig, RunControl, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Counter {
    value: i64,
}

impl langgraph_rs::State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let graph = StateGraph::<Counter>::new()
        .add_node("slow", |_state: &Counter| {
            thread::sleep(Duration::from_millis(50));
            Ok(NodeOutput::new().set("value", 1))
        })
        .add_node("report", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("slow")
        .add_edge("slow", "report")
        .add_edge("report", langgraph_rs::END)
        .compile()?;

    let control = RunControl::new();
    let handle = {
        let control = control.clone();
        thread::spawn(move || {
            let config = RunConfig::new().with_control(control);
            graph.invoke(&Counter::default(), &config)
        })
    };
    thread::sleep(Duration::from_millis(10));
    control.request_drain("user stop");
    let _ = handle.join().expect("the run thread finishes");
    Ok(())
}
```

`RunControl` 是共享标志之上的句柄，克隆与原件看到同一份状态。在异步图中，`wait_aborted()` 用来等待标志，
而不是休眠。

## 在节点内部停手

节点可以自己请求停手，这也是长循环决定「本次运行已做够」的方式。请求通过节点所在的运行时传递。

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained
from langgraph_rs.runtime import get_runtime


def node(state):
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", node)
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "node-stop"}}

try:
    app.invoke({"value": 0}, config)
except GraphDrained as exc:
    print("drained:", exc.reason)      # drained: shutdown

print(app.get_state(config).values)    # {'value': 1}
print(app.get_state(config).next)      # ('b',)
```

节点自身的写入属于那个跑完的 step，因此得以保留。请求停手不会截断节点：返回值照常作为写入合并。

## 放弃流

关闭流同样是一次 drain 请求。提前关闭的生成器不能让运行在后台继续，因此引擎在下一个边界停手。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stream-stop"}}

stream = app.stream({"value": 0}, config)
print(next(iter(stream)))         # 节点 "a" 产出的数据块
stream.close()

snapshot = app.get_state(config)
print(snapshot.values)            # {'value': 1}
print(snapshot.next)              # ('b',)
```

在遍历流的循环里 `break`，只要生成器随后被关闭，效果相同。

## 保留了什么

| 情况 | `values` | `next` | 错误 |
|---|---|---|---|
| 第一个 super-step 之前 drain | 空：还没有 step 跑过 | `('__start__',)` | `GraphDrained` |
| 两个 super-step 之间 drain | 已提交的全部内容 | 从未开始的任务 | `GraphDrained` |
| 在节点内部请求 drain | 含该节点写入的状态 | 它之后的那个节点 | `GraphDrained` |
| 某个 super-step 执行中 abort | 该步之前的状态 | 被丢弃那一步的任务 | `RuntimeError` |
| 在边界处 abort | 已提交的全部内容 | 从未开始的任务 | `RuntimeError` |

没有 checkpointer 就没有东西可保留：错误只携带原因，也不存在可以恢复的线程。依赖停手之前先挂一个 saver。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 期望节点在中途停下 | 节点跑到自己的返回值 | 在节点内部检查控制标志，或把工作拆成多个 step |
| 把 `GraphDrained` 当成失败 | 重试会重放整次运行 | 捕获它，然后从线程继续 |
| 复用已经 drain 的 `RunControl` | 下一次运行在第一步之前就停下 | 每次运行新建句柄 |
| 优雅关停时调用 `abort()` | 进行中的 super-step 被丢弃 | 调用 `request_drain(reason)` |
| 没有 saver 就停手 | 部分状态之后无法定位 | 编译时配 checkpointer |
| 认为原因会传给每个观察者 | 第一个原因生效，后续请求保持它 | 在调用点记录原因 |

## 下一步

- [应用结构](application-structure.md) — 承载一张图的项目该如何组织
- [测试](testing.md) — 测试节点、整图、检查点、中断与失败
- [本地运行一个服务](local-server.md) — 在没有内置服务器的情况下用 HTTP 暴露编译后的图
