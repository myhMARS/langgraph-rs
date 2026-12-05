# 自定义流通道

<p class="subtitle">不进入状态、直接送往界面的进度与部分结果。</p>

界面常常需要不属于图状态的数据：一条进度提示、一份部分文档、一找到就要展示的引用来源。
`stream_mode="custom"` 承载的正是这类数据，而状态里什么都不会变。自定义值是节点运行期间发出的数据块：
它不会合并进通道，不会写进检查点，也不会被 `invoke` 返回。

这个性质就是重点。进度百分比不该放进状态，因为它每次重放都不同，会撑大检查点，还会出现在每一份 `values`
快照里。自定义通道把它留在持久记录之外，同时仍然送达请求它的消费方。

## 自定义通道

一个节点有两路输出：它返回的通道写入，以及它在运行期间发出的数据块。只有第一路会进入状态。

<figure class="dg">
--8<-- "snippets/diagrams/channels-custom.zh.svg"
<figcaption><strong>图 1。</strong>一个节点喂两条道：自定义块直接交给消费方，通道写入经过合并进入检查点。</figcaption>
</figure>

上面一条道是临时的。自定义块在节点执行期间产生，交给流 sink 之后就被忘记；恢复一次运行不会重放它。下面
一条道是持久的：写入经过 reducer 合并，成为下一次调用要恢复的检查点的一部分。两条道互不可见，因此自定义
载荷可以是任意形状，不需要 schema。

## 从节点写入

`get_stream_writer()` 返回一个绑定当前运行的写入器。每次调用产生一个数据块，顺序即节点写入的顺序。

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def retrieve(state):
    writer = get_stream_writer()
    writer({"channel": "status", "stage": "searching"})
    writer({"channel": "status", "stage": "ranking"})
    return {"documents": ["doc-1", "doc-2"]}

graph = lg.StateGraph({"documents": "last_value"})
graph.add_node("retrieve", retrieve)
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

chunks = list(graph.compile().stream({"documents": []}, stream_mode="custom"))
for chunk in chunks:
    print(chunk["channel"], chunk["stage"])      # status searching、status ranking
```

两次写入调用产生两个数据块，节点的返回值不受影响。同样的效果也可以用模块级辅助函数完成，在函数体里更短：

```python
import langgraph_rs as lg

def step(state):
    lg.custom({"channel": "progress", "done": 1, "total": 2})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)

print(list(graph.compile().stream({"n": 0}, stream_mode="custom")))
# [{'channel': 'progress', 'done': 1, 'total': 2}]
```

两个辅助函数在节点之外都会失败：写入器需要当前运行的上下文，因此在普通代码里调用会抛错，而不是悄悄丢掉
这个值。这种失败是刻意的 —— 没有运行存在的地方发出的数据块也没有消费方可以送达。

## 读取数据块

`stream_mode="custom"` 直接产出载荷，顺序即发出顺序。与其它模式组合时，每个块以 `(模式, 载荷)` 对出现，
因此同时需要状态的消费方可以按模式分发。

```python
import langgraph_rs as lg

def step(state):
    lg.custom({"channel": "progress", "done": 1, "total": 2})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)
app = graph.compile()

for mode, payload in app.stream({"n": 0}, stream_mode=["custom", "values"]):
    print(mode, payload)
# values {'n': 0}
# custom {'channel': 'progress', 'done': 1, 'total': 2}
# values {'n': 1}
```

自定义块在节点发出时送达，而不是在 super-step 结束时，因此它是唯一能在慢节点内部报告进度的模式：在一次
长调用之前写下的数据块，会在该调用返回之前到达消费方。

## 一条道上的具名通道

运行时只有一条自定义通道。载荷里的名字就是客户端区分通道的依据，一个带稳定键的字典已经够用：

| 载荷 | 客户端 |
|---|---|
| `{"channel": "status", "stage": …}` | 进度指示器 |
| `{"channel": "document", "text": …}` | 增量结果列表 |
| `{"channel": "citation", "source": …}` | 来源面板 |

客户端按 `channel` 过滤；图不需要知道谁在监听，一个节点也可以通过同一个写入器发出多种消息。信封保持小
而稳定，过滤才不需要给载荷做版本化。

"每种关注点一个自定义通道"并不在 API 里：只有一种 `custom` 模式，信封就是复用层。需要类型化访问的消费方
在一个辅助函数里把信封构造一次，所有节点共用它。

## Rust 侧

Rust API 通过自由函数暴露同一条通道，数据块变体会带上发出它的节点名。

| 条目 | 签名或形状 |
|---|---|
| `custom(value)` | `fn custom(value: impl Serialize) -> Result<()>` |
| `get_stream_writer()` | `fn get_stream_writer() -> impl Fn(Value) -> Result<()> + Clone` |
| `StreamChunk::Custom` | `{ node: String, value: Value }` |
| `StreamMode::Custom` | 通过 `stream_modes_with` 或 `RunConfig::with_stream_modes` 选中 |

在节点之外调用 `custom` 会返回错误 `custom() can only be called from inside a running graph node`，
这是 Python 侧那条规则在 Rust 里的说法。写入器实现了 `Clone`，节点可以把它交给在同一任务内运行的闭包。

`StreamChunk::Custom` 带节点名，因此 sink 不需要追踪当前是哪个节点在运行，就能把进度归到某一步。

## 什么该走自定义通道

| 数据 | 走哪条 | 什么时候选 |
|---|---|---|
| 进度百分比、阶段名 | 自定义 | 值是临时的，每次尝试都不同 |
| 部分模型输出 | 自定义或 `messages` | 文本需要边生成边渲染 |
| 检索到的文档 | 先自定义，再进状态 | 界面要在这一步结束前展示 |
| 工具参数与结果 | `tools` | 载荷属于工具生命周期事件 |
| 后续步骤要读的任何东西 | 状态 | 下一个 super-step 的节点必须看到它 |
| 恢复时必须保留的任何东西 | 状态 | 暂停的运行要继续使用它 |

规则很简单：后续 super-step 要读的，放进通道；只有人或界面在运行期间看的，自定义通道更省。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 收不到任何自定义块 | 只请求了 `values` 或 `updates` | 在模式列表里加上 `"custom"` |
| 恢复之后某个值不见了 | 自定义块不持久化 | 重新发出，或写进状态 |
| 辅助函数抛 `custom() can only be called…` | 在节点之外调用了 | 在节点函数内部发出 |
| 数据块在步骤结束之后才到 | 与其它模式交错 | 读 `(模式, 载荷)` 对 |
| 客户端分不清种类 | 载荷没有稳定键 | 在信封里放 `channel` |
| 一个监听者消费了另一个的数据 | 通道是共享的 | 每个消费方按 `channel` 过滤 |
| 状态因为界面数据而膨胀 | 数据被写进了通道 | 移到自定义通道 |

## 下一步

- [中断](interrupts.md) — 在节点内部暂停、查看状态、带着答案继续
- [子图](subgraphs.md) — 把编译好的图当作节点，拥有自己的命名空间
- [并行](parallelism.md) — superstep、扇出、汇合与 `Send`
