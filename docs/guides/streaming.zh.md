# 流式输出

<p class="subtitle">流式输出状态更新、自定义事件、模型 token 与工具调用。</p>

`invoke` 只返回最终状态；`stream` 在运行过程中逐块返回。这是观察"暂停之前发生了什么"的方式。一条流是
同一批 super-step 的投影：一次运行同时产生状态快照、逐节点写入、模型 token、自定义事件与任务记录，调用方
选择消费哪些。

流式不影响图做什么。同一次运行、同样的检查点、同样的暂停位置都不变，变的只是承载进度的通道。

## 一次运行，多条投影

每个模式都是同一次运行的不同视图：合并后的状态、写入、token、自定义事件，或引擎自己的任务记账。

<figure class="dg">
--8<-- "snippets/diagrams/stream-projections.zh.svg"
<figcaption><strong>图 1。</strong>一次调用产生多种投影；每个块只属于一个模式，同时请求多个模式时每个块都会带上自己的模式。</figcaption>
</figure>

左侧的运行卡片是唯一的产出者。每张模式卡片都是对引擎已经发出的块做过滤，所以请求两个模式并不会把图跑两遍。
只请求一个模式时载荷直接返回；请求一个列表时每个块都变成 `(模式, 载荷)` 对 —— 即使列表里只有一个元素。

## 模式与块形状

| `stream_mode` | 块内容 | 用途 |
|---|---|---|
| `"values"` | 每步之后的完整状态，从播种的输入开始 | 渲染当前状态 |
| `"updates"` | 每个有写入的节点的 `{节点: 写入}` | 逐步日志 |
| `"custom"` | 节点用 `custom(...)` 发出的内容 | 不属于状态的进度 |
| `"messages"` | `(消息块, 元数据)` | 模型 token 流 |
| `"debug"` | `task` 与 `task_result` 记录 | 引擎级追踪 |
| `"tasks"` | 每个任务一条开始记录与一条结束记录 | 并发与耗时 |
| `"checkpoints"` | 每个落盘检查点一条记录 | 把进度与 id 关联 |
| `"tools"` | `tool-started`、`tool-output-delta`、`tool-finished`、`tool-error` | 工具调用界面 |

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
print(list(app.stream({"value": 0}, stream_mode="updates")))
# [{'a': {'value': 1}}, {'b': {'value': 2}}]
print(list(app.stream({"value": 0}, stream_mode="values")))
# [{'value': 0}, {'value': 1}, {'value': 2}]
```

`values` 包含播种的输入，所以块数比 super-step 数多一个。`updates` 每个有写入的节点一块，因此它直接对应
"刚刚发生了什么"。

`debug` 不需要额外配置：它为引擎调度的每个任务产出
`{"type": "task" | "task_result", "step": …, "payload": …}` 字典。`checkpoints` 则需要 checkpointer，
因为它报告的是每一步落盘的记录；带 checkpointer 的图在流式运行时同样需要 `thread_id`。

## 读取流

Python API 里 `stream` 是迭代器，消费方可以打印、转发或提前停止。提前停止不会破坏运行：已提交的
super-step 保持已提交，其余在下一个边界被放弃。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for chunk in app.stream({"value": 0}, stream_mode="updates"):
    for node, writes in chunk.items():
        print(node, writes)          # a {'value': 1}，然后 b {'value': 2}
```

异步消费方用 `astream`，模式相同：

```python
import asyncio
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)
app = graph.compile()

async def main():
    seen = []
    async for chunk in app.astream({"value": 0}, stream_mode="updates"):
        seen.append(chunk)
    return seen

print(asyncio.run(main()))       # [{'a': {'value': 1}}]
```

## 组合模式

传一个列表时每个块都变成 `(模式, 载荷)` 对，顺序即引擎产出它们的顺序。顺序是交错的：step 1 的 `values`
块先于 step 1 的 `updates` 块，只是因为引擎先发出了它，因此消费方应按模式分发，而不是依赖固定序列。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
app = graph.compile()

for mode, payload in app.stream({"value": 0}, stream_mode=["values", "updates"]):
    print(mode, payload)
# values {'value': 0}
# updates {'a': {'value': 1}}
# values {'value': 1}
# updates {'b': {'value': 2}}
# values {'value': 2}
```

## 推送式流

Python API 交出的是迭代器，但底层引擎是推送式的，Rust API 直接把这种形状暴露出来：一个 sink 函数在运行
继续的同时接收每个块。

<figure class="dg">
--8<-- "snippets/diagrams/stream-push.zh.svg"
<figcaption><strong>图 2。</strong><code>stream()</code> 在运行结束后收集所有块，<code>stream_with()</code> 则在每个块产生时调用 sink。</figcaption>
</figure>

```rust
// 摘自 examples/streaming/native_demo.rs
let chunks = graph
    .stream(&DemoState::default(), &RunConfig::new())
    .expect("graph streams");
chunks
    .into_iter()
    .filter_map(|chunk| match chunk {
        StreamChunk::Updates { node, update, .. } => Some(json!({ node: update })),
        _ => None,
    })
    .collect::<Vec<_>>()
```

`stream` 只是一层薄包装：`stream_with(&self, input: &S, config: &RunConfig, sink: F) -> Result<S>`，
其中 `F: FnMut(StreamChunk)`，逐块推送并返回最终状态。`stream_modes_with` 再加上模式过滤，sink 只会看到
它请求过的模式。Rust crate 里没有 `Stream` 类型，也没有 `next().await` 游标 —— 消费者就是一个被调用的
函数，这让 API 在阻塞式图里同样可用。

多数块在 super-step 边界送达，因此慢节点表现为"晚到的块"，而不是长时间的沉默之后突然全部到达。自定义块
是例外：节点写出它的那一刻就交给了消费方。

## 消息与工具事件

`stream_mode="messages"` 以 `(块, 元数据)` 承载模型输出。节点也可以自己发消息，这是非模型节点接入同一条
投影的方式。

```python
import langgraph_rs as lg

def emit(state):
    lg.message({"content": "halfway"})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("emit", emit)
graph.add_edge(lg.START, "emit")
graph.add_edge("emit", lg.END)

for message, metadata in graph.compile().stream({"n": 0}, stream_mode="messages"):
    print(message.content, metadata["langgraph_node"])   # halfway emit
```

`metadata` 指出是哪个节点发出的（`langgraph_node`）以及步数，对话界面正需要它把 token 贴到正确的气泡上。
工具事件用 `stream_mode="tools"`；`ToolNode` 发出 `tool-started`、`tool-finished` 与 `tool-error` 及其
调用载荷，失败的工具会先作为事件报告，之后才变成一条错误消息。

## 子图命名空间

`subgraphs=True` 时每个块都是 `(命名空间, 载荷)`。顶层用空元组，嵌套图用它的检查点命名空间。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

for namespace, payload in outer.compile().stream({"x": 0}, stream_mode="updates", subgraphs=True):
    print(namespace, payload)
# ('sub:…',) {'i': {'x': 1}}
# ()          {'sub': {'x': 1}}
```

不传 `subgraphs=True` 时子图的块完全不会转发；父图只报告子图节点自己的写入。

## 选择模式

| 需求 | 模式 | 什么时候选 |
|---|---|---|
| 每步之后展示当前状态 | `values` | 界面渲染整份状态 |
| 记录哪个节点写了什么 | `updates` | 每次写入都要能归因 |
| 流式输出模型 token | `messages` | 首个 token 的延迟重要 |
| 展示不属于状态的进度 | `custom` | 百分比或部分文档没有对应通道 |
| 把块与检查点关联 | `checkpoints` | 消费方要按 id 恢复或去重 |
| 调试调度 | `tasks` 或 `debug` | 任务的数量与时机是问题所在 |
| 驱动工具调用界面 | `tools` | 要渲染工具参数与结果 |

生产环境的消费方通常同时请求两三个模式：`messages` 用于对话记录，`updates` 用于步骤日志，`custom` 用于
进度。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 一个块都没有 | 图带 checkpointer，但运行没有线程 | 传 `thread_id` |
| 期望字典却拿到元组 | 请求了模式列表 | 解包 `(模式, 载荷)` |
| `checkpoints` 没有任何输出 | 没有配置 checkpointer | 编译时挂 saver |
| 子图的块从不出现 | `subgraphs` 默认为假 | 传 `subgraphs=True` |
| 块的顺序出乎意料 | 多个模式交错 | 按模式分发，不要按位置 |
| 流出的值看起来慢一步 | `values` 报告合并之后的状态 | 读 `updates` 看写入本身 |
| 取消流之后工作丢了 | 取消发生在下一个边界 | 先提交再取消，或恢复该线程 |

## 下一步

- [事件流](event-streaming.md) — 用类型化投影替代原始数据块的运行对象
- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
- [中断](interrupts.md) — 在节点内部暂停、查看状态、带着答案继续
