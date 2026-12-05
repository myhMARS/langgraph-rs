# 事件流

<p class="subtitle">用类型化投影替代原始数据块的运行对象。</p>

`stream` 交出原始数据块：每个流模式一种值。**事件流**交出一个运行对象，它的属性是同一次运行上的类型化
投影 —— `run.values`、`run.messages`、`run.subgraphs`、`run.interrupts`、`run.output` —— 消费方读的是
形状，而不是对模式字符串做分发。

两套 API 位于本仓库的两侧，差异很重要。Python 侧实现了 LangGraph 的 `stream_events`（v3）与
`astream_events`（v2）。Rust crate **没有**：没有事件总线，没有 `stream_events`，也没有 `Stream` 类型。
Rust 的等价物是在 `StreamChunk` 上做过滤的 sink，下文描述它，而不是凭空发明一个。

## 这里的事件流指什么

运行对象是同一次运行的扇出：每个投影有自己的队列，读其中一个不会消费另一个。在 Rust crate 里，同一次运行
是一串数据块，投影就是代码。

<figure class="dg">
--8<-- "snippets/diagrams/events-shapes.zh.svg"
<figcaption><strong>图 1。</strong>Python 侧提供带投影的运行对象与 LangChain 风格的事件迭代器；Rust crate 只提供数据块与模式。</figcaption>
</figure>

左栏是 Python 表面：`stream_events` 返回一个上下文管理器，其属性是队列；`astream_events` 返回更早的
`on_chain_*` 字典。右栏是 Rust 表面：一次带 sink 的调用，外加对数据块变体的 `match`。玫瑰色那张卡片
标出的就是后面几节要绕开的缺口。

## 运行对象（Python）

`stream_events` 返回一个上下文管理器。对象创建时运行尚未开始；在消费投影时才运行，退出上下文时关闭。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()

with app.stream_events({"n": 0}, version="v3") as run:
    print([state["n"] for state in run.values])   # [0, 1]
    print(run.output)                             # {'n': 1}
    print(run.interrupted)                        # False
```

`run.output` 是最终状态 —— 与 `invoke` 会返回的对象相同。`run.values` 在每个 super-step 之后产出状态，
从输入开始，和 `stream_mode="values"` 一致。

每个投影都是**单消费者**。对 `run.values` 迭代两次会抛出
`RuntimeError: StreamChannel already has a subscriber; use .tee(n) for fan-out.`。需要两个读取者的调用方
应当只写一个循环，把每个值同时交给两个消费者，或对底层通道做 tee。

| 投影 | 产出 | 已验证的场景 |
|---|---|---|
| `run.values` | 每个 super-step 之后的状态 | 已完成的运行 |
| `run.messages` | 模型流式输出的消息块 | 模型或 `message()` 的输出 |
| `run.subgraphs` | 按子图路径命名空间的子运行 | 嵌套图 |
| `run.interrupts`、`run.interrupted` | 中断载荷，以及运行是否暂停 | 已暂停的运行 |
| `run.output` | 最终状态 | 任何产出了状态的运行 |
| `run.lifecycle` | 生命周期记录 | 保留字段；上述运行中为空 |

## 中断作为数据

暂停的运行在这里不是异常：先消费投影，再读 `run.interrupts`。在完成之前暂停的运行可能完全没有状态快照，
因此有用的字段是中断列表与 output。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "events"}}

with app.stream_events({"answer": ""}, config, version="v3") as run:
    print(run.interrupted)                 # True
    print(run.interrupts[0].value)         # approve?
    print(run.output)                      # {'answer': ''} —— 最后已知的状态
```

恢复是在同一线程上的新调用：`stream_events(Command(resume=...), config, version="v3")` 会报告恢复那一步
前后的状态，它的 `run.output` 是最终状态。答案由节点消费，而不是由运行对象消费。

## LangChain 风格的事件（Python）

`astream_events(version="v2")` 产出经典的 `on_chain_start` / `on_chain_stream` / `on_chain_end` 字典。
它服务于已经在消费这种形状的集成，而不是第二套状态 API。

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

async def main():
    names = []
    async for event in app.astream_events({"n": 0}, version="v2"):
        names.append(event["event"])
    return names

print(asyncio.run(main())[:3])      # ['on_chain_start', 'on_chain_start', 'on_chain_stream']
```

事件字典带 `name`、`data` 与 `metadata`，对应 LangChain 的回调协议。这条流是单个迭代器，按顺序消费，这也
是 v2 事件只存在于异步方法上的原因：`stream_events(version="v2")` 抛出 `NotImplementedError`，消息说明
同步调用只支持 `version='v3'`，更早的版本请用 `astream_events`。

## Rust 的等价物

Rust crate 有八个 `StreamMode` 取值与十一个 `StreamChunk` 变体，没有任何类似 `stream_events` 的东西。
投影要自己写：对数据块做 `match`，累积消费方需要的部分；`stream_modes_with` 让 sink 看不到它没有请求的
模式。

```rust
// 摘自 examples/streaming/native_demo.rs
let chunks = graph
    .stream(&DemoState::default(), &RunConfig::new())
    .expect("graph streams");
let updates: Vec<Value> = chunks
    .iter()
    .filter_map(|chunk| match chunk {
        StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
        _ => None,
    })
    .collect();
```

把 Python 的投影映射到这个形状：

| Python | Rust 等价物 | 已验证的形状 |
|---|---|---|
| `run.values` | 收集 `StreamChunk::Values` | `Values { step, values }` |
| `run.messages` | 收集 `StreamChunk::Message` | `Message { node, message, metadata }` |
| `run.interrupts` | 收集 `StreamChunk::Interrupt` | `Interrupt { node, id, value, … }` |
| `run.subgraphs` | 打开 `stream_subgraphs(true)` 并匹配 `StreamChunk::Subgraph` | `Subgraph { namespace, chunk }` |
| `run.output` | 运行的返回值 | `invoke` / `stream_with` 返回 `S` |
| `run.lifecycle` | 无 | crate 里没有生命周期流 |

`StreamChunk::Usage` 与 `StreamChunk::Interrupt` 没有自己的模式，即使给了模式列表也会被转发，因此中断能
到达经过过滤的 sink。其余数据块由 `matches_modes` 过滤。

## 选择 API

| 需求 | API | 什么时候选 |
|---|---|---|
| 读状态快照与最终值 | `stream_events`（Python，v3） | 消费方以"这次运行"为单位思考，而不是以模式为单位 |
| 一个投影一个读取者 | `stream_events`（Python，v3） | 一个面板要消息，另一个要状态 |
| 复用已有的 LangChain 事件消费方 | `astream_events`（Python，v2） | 集成已能处理 `on_chain_*` |
| 在 Rust 里自己搭投影 | `stream_modes_with` + `match` | 直接使用 crate |
| 只要最终状态 | `invoke` | 不需要观察运行中间过程 |

同时需要运行对象与原始模式的 Python 程序可以调用 `stream_events` 再读 `run.values`，模式成为实现细节。
Rust 程序则自己构造所需投影，因为没有对象可以索取。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 抛 `StreamChannel already has a subscriber` | 同一个投影被迭代了两次 | 只保留一个循环，或对通道做 tee |
| 暂停的运行 `run.values` 为空 | 运行没有完成任何一步 | 读 `run.interrupts` 与 `run.output` |
| `version="v2"` 抛 `NotImplementedError` | 同步运行对象只支持 v3 | v2 形状请用 `astream_events` |
| Rust 里没有 `stream_events` | crate 没有事件总线，也没有 `Stream` 类型 | 在 sink 里过滤 `StreamChunk` |
| Rust 的 `Subgraph` 块从不出现 | `stream_subgraphs` 默认为假 | 在运行配置里打开 |
| 过滤后的 sink 里没有中断块 | 中断没有模式 | 它们不受模式列表影响，始终转发 |

## 下一步

- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
- [中断](interrupts.md) — 在节点内部暂停、查看状态、带着答案继续
- [子图](subgraphs.md) — 把编译好的图当作节点，拥有自己的命名空间
