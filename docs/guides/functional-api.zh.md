# Functional API

<p class="subtitle">用持久化、中断与流式能力包装普通函数。</p>

Functional API 让普通函数跑在与图相同的运行时之上：函数被包成 **entrypoint**，它发起的调用被包成
**task**，运行时负责记录哪些工作已经完成。entrypoint 是调用方直接执行的函数；task 是结果会被记住的
函数，因此恢复运行时不会重复已经完成的工作。当逻辑本身已经是一个带分支和循环的函数、只缺持久化机制时，
这种风格最合适。若多个步骤要读写同一份共享状态，或流程需要先画出来再写，[Graph API](graph-api/index.md)
仍是更好的选择。

## 两个装饰器

entrypoint 是调用方执行的函数，task 是 entrypoint 调用的函数。装饰器不引入新的执行模型：`@entrypoint`
会编译出一张名为 `entrypoint` 的单节点图，因此检查点、中断、流式与重试机制照常可用；`@task` 记住单次调用
的结果，键由任务名与输入共同决定。

<figure class="dg">
--8<-- "snippets/diagrams/func-entrypoint-tasks.zh.svg"
<figcaption><strong>图 1。</strong>一个 entrypoint 在两条独立链条上调用四个 task，每个完成的结果都会记录在 entrypoint 的检查点上。</figcaption>
</figure>

从左往右读这张图：调用方执行一次 entrypoint，函数体作为单个节点运行，其中的每次 task 调用都是普通函数
调用。上方链条把一个 task 的结果传给下一个，这是流水线的写法；下方链条与它毫无共享。两条链条都一次只执行
一个调用，因为 task 调用是内联的 —— 两行表示彼此独立的工作，而不是并行的工作。右侧的色带是检查点：
entrypoint 的返回值成为本次运行的输出，已完成任务的结果存在它旁边，恢复时可直接取用而无需重跑函数体。

## 任务结果存放在哪里

任务结果有三个存放位置，区别在于能存活多久。实现位于 `src/functional.rs`，`tests/functional.rs` 里的
测试逐行覆盖了下表。

| 存放位置 | 由什么启用 | 存活范围 |
|---|---|---|
| 单次运行的结果缓存 | 始终存在 | 一次运行 |
| `Checkpoint.task_results` | 编译时配置 checkpointer | 同一线程的恢复运行 |
| store 命名空间 `["functional", <task>]` | 图或运行上挂载 `BaseStore` | 之后的所有运行 |

这个区分之所以重要，是因为两个长寿命层回答的是不同问题。检查点回答"这个线程已经做过这一步"，所以
entrypoint 中间的 `interrupt()` 在恢复时不需要额外代价。store 回答"这个输入在某处已经算过"，所以另一个
使用相同输入的线程可以复用第一个线程的成果。

!!! note "任务身份来自输入，而不是调用点"
    任务结果以任务名加上输入序列化后的哈希为键。输入相同的两次调用共享同一个结果，输入不同则重新执行。
    因此输入必须可 JSON 序列化且稳定：两次运行中序列化结果不同的值会让缓存失效。

## 第一个 entrypoint

最小的程序：一个 task、一个 entrypoint、一个检查点。

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint, task


@task
def double(n: int) -> int:
    return n * 2


@entrypoint(checkpointer=InMemorySaver())
def workflow(n: int) -> int:
    return double(n).result() + 1


config = {"configurable": {"thread_id": "functional"}}
print(workflow.invoke(3, config))            # 7
print(workflow.get_state(config).values)     # 7
```

有三点值得注意：

- entrypoint 的参数就是整次运行的输入，返回值就是整次运行的输出。这里没有需要声明的通道 schema，
  `get_state(...).values` 报告的就是返回的值。
- `.result()` 用来取出 task 调用的结果。拿到句柄时调用本身已经执行完毕，所以 `.result()` 不会等待尚未
  开始的工作。
- `thread_id` 让检查点可被寻址。缺少它时 checkpointer 会直接报错，而不是猜一个线程。

## task 是内联执行的

task 调用会立即执行函数并返回一个已完成的句柄，因此两次调用的耗时是两者之和，而不是两者的最大值 ——
这与把两个节点排进同一个 super-step 的图恰好相反。

```python
import time

import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task


@task
def slow(n: int) -> int:
    time.sleep(0.2)
    return n


@entrypoint()
def workflow(n: int) -> int:
    first = slow(n)          # 函数体在这里执行
    second = slow(n + 1)     # ……这一次在它之后执行
    return first.result() + second.result()


started = time.perf_counter()
print(workflow.invoke(1), round(time.perf_counter() - started, 1))   # 3 0.4
```

并行调度任务被明确列为该实现的限制，而不是某个缺失的开关。Rust 侧提供了显式的并发写法：
`functional::async_task` 返回的 `AsyncTaskCall` 的 `call` 是一个 future，彼此独立的调用可以用
`tokio::join!` 一起 await。

## 中断与恢复

`interrupt()` 在 entrypoint 中的行为与在节点内完全一致。运行暂停，调用方收到中断载荷，
`Command(resume=...)` 通过从头重跑该函数继续；已完成的任务从检查点取结果，不再执行。

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint, task

runs = []


@task
def prepare(n: int) -> int:
    runs.append(n)
    return n * 10


@entrypoint(checkpointer=InMemorySaver())
def flow(n: int) -> str:
    first = prepare(n).result()
    answer = lg.interrupt("approve?")
    return f"{first}:{answer}"


config = {"configurable": {"thread_id": "approval"}}
print(flow.invoke(2, config))                          # {'__interrupt__': [Interrupt(...)]}
print(flow.invoke(lg.Command(resume="yes"), config))   # 20:yes
print(runs)                                            # [2] —— prepare 只跑了一次
```

重跑是机制本身，而记录下来的任务结果让它变得廉价。`interrupt()` 之前的所有代码都会执行第二次，被跳过的
只有任务函数体。

## `entrypoint.final` 与 `previous`

一次运行常常有两个不同结果：调用方应该看到的值，以及同一线程下一次运行应当继承的值。
`entrypoint.final(value=…, save=…)` 把两者分开，名为 `previous` 的参数会收到上一次运行保存的值。

```python
import langgraph_rs as lg
from langgraph_rs.checkpoint.memory import InMemorySaver
from langgraph_rs.func import entrypoint


@entrypoint(checkpointer=InMemorySaver())
def total(n: int, previous=None) -> int:
    running = (previous or 0) + n
    return entrypoint.final(value=running, save=running * 100)


config = {"configurable": {"thread_id": "counter"}}
print(total.invoke(1, config))     # 1
print(total.invoke(2, config))     # 102 —— previous 是保存下来的 100
```

线程的第一次运行中 `previous` 为 `None`，示例因此用 `or 0` 兜底。保存的值写入一个私有通道，所以它能存活
下来，又不会出现在调用方看到的结果里。

## 流式

`stream()` 默认使用 `updates`，entrypoint 会把引擎的块转换回 functional API 承诺的形状：每个完成的任务
一块，最后是 entrypoint 的返回值。

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task


@task
def double(n: int) -> int:
    return n * 2


@entrypoint()
def workflow(n: int) -> int:
    return double(n).result() + double(n + 1).result()


print(list(workflow.stream(1)))                        # [{'double': 2}, {'double': 4}, {'workflow': 6}]
print(list(workflow.stream(1, stream_mode="values")))  # [6]
```

恢复运行时块列表会被裁剪：暂停前已经执行过的任务不会再作为更新出现，消费者因此能对每个任务结果只看到
一次。

## 两种 API 之间如何选择

两套 API 共用同一个运行时、同一批 checkpointer 与 store，所以问题在于形状，而不在于能力。

| 场景 | 选择 | 原因 |
|---|---|---|
| 已经是一个带循环与分支的函数式流水线 | Functional API | 控制流留在 Python 里，只增加持久化 |
| 少量彼此独立、需要缓存的调用 | Functional API | `@task` 提供缓存，不需要状态 schema |
| 线性流程中间需要人工审批 | Functional API | entrypoint 内部的 `interrupt()` 会暂停整次运行 |
| 多个步骤读写同一份共享状态 | [Graph API](graph-api/index.md) | 通道与 reducer 能把共享关系表达清楚 |
| 环需要可见、可流式、可按步检查 | [Graph API](graph-api/index.md) | 每个 super-step 都可观察；函数体只是一个 step |
| 流程需要画给评审看 | [Graph API](graph-api/index.md) | `compile()` 会产出图；函数体没有可画的图 |
| 需要为每一步配置重试或超时 | [Graph API](graph-api/index.md) | 策略挂在节点上，而不是挂在任务装饰器上 |

一条经验法则：如果函数本来就要写，就用 functional 风格；如果流程的形状本身是设计对象，就用 Graph API。

## 常见陷阱

| 陷阱 | 会发生什么 | 处理方式 |
|---|---|---|
| 期待两次 task 调用重叠执行 | 调用是内联的，耗时相加 | 改用 Graph API，或在 Rust 里用 `async_task` 配合 `tokio::join!` |
| 没有 store 或 checkpointer 却依赖缓存 | 每次运行都会重跑任务 | 挂载 `BaseStore` 或 checkpointer |
| 两次运行之间改变了 task 的输入 | 键发生变化，缓存落空 | 保持输入稳定且可序列化 |
| 把 `retry_policy=` 或 `timeout=` 传给装饰器 | Python 装饰器接受这些关键字但不使用 | 在图里给节点挂策略，或在调用处重试 |
| 在一次运行之外调用 task | 结果算出来但不会被记录 | 在 entrypoint 函数体内部调用 task |
| 以为 `previous` 有默认值 | 线程第一次运行时它是 `None` | 像示例那样用默认值兜底 |

## Rust 侧的 functional API

Rust crate 暴露了同一对函数：`functional::task` 与 `functional::entrypoint`。`entrypoint` 返回一张只有
单个节点的 `StateGraph`，所以 `compile()` 与 `compile_with()` 的行为和手写图完全一致。

```rust
// From tests/functional.rs (functional API suite).
use std::sync::Arc;

use langgraph_rs::functional::{entrypoint, task};
use langgraph_rs::{InMemoryStore, RunConfig, State, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Doc {
    value: i64,
}

impl State for Doc {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let add = task("add-one", |input: i64| Ok(input + 1));
    let store = Arc::new(InMemoryStore::new());

    let graph = entrypoint(move |state: Doc| {
        let first = add.call(state.value)?;
        let second = add.call(first)?;
        Ok(Doc { value: second })
    })
    .with_store(store.clone())
    .compile()
    .unwrap();

    let first = graph.invoke(&Doc { value: 1 }, &RunConfig::new()).unwrap();
    assert_eq!(first.value, 3);
}
```

`TaskCall::call` 按值接收任务输入并返回输出，所以 entrypoint 闭包写起来和 Python 函数一致。挂上 store 后，
用相同输入第二次 `invoke` 会返回已记录的结果，任务函数体不再执行。

## 下一步

- [异步](async.md) — 等待异步节点、并发执行 superstep，并安全取消
- [用 Graph API 思考](thinking-in-graph-api.md) — 决定一张图可读性的五个选择
- [工作流与智能体](workflows-and-agents.md) — 六种编排形状，每种都是一个完整程序
