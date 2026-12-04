# 自定义流通道

<p class="subtitle">不进入状态、直接送往界面的进度与部分结果。</p>

界面经常需要图状态之外的数据：进度提示、部分文档、刚找到的引用。`stream_mode="custom"` 承载的正是这些，
状态本身不因此改变。

## 从节点到订阅方

节点用 `get_stream_writer()` 写入值；消费方通过 `stream_mode="custom"` 读取，此时节点仍在运行。

```mermaid
sequenceDiagram
    participant Node as 节点
    participant Engine as 引擎
    participant Consumer as 消费方
    Node->>Engine: writer 进度已过半
    Engine-->>Consumer: custom 块，节点仍在跑
    Node->>Engine: 返回节点写入
    Engine-->>Consumer: 该步之后的 values 块
```

自定义通道只承载进度：节点写进去的内容既不会进入状态，也不会进入检查点。

## 写入通道

`get_stream_writer()` 返回绑定当前运行的写入器。每调用一次就是一个数据块，顺序与节点写入的顺序一致。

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
    print(chunk["channel"], chunk["stage"])      # status searching, status ranking
```

## 在单条流上区分命名通道

运行时只有一条自定义车道，所以载荷里的名字才是客户端区分通道的依据。带一个稳定键的 dict 就够了：

| 载荷 | 客户端用途 |
|---|---|
| `{"channel": "status", ...}` | 进度指示器 |
| `{"channel": "document", ...}` | 增量结果列表 |
| `{"channel": "citation", ...}` | 引用面板 |

客户端按 `channel` 过滤；图不需要知道谁在监听。

## 与其它模式组合

自定义块通常与 `values`（最终状态）、`tasks`（步骤状态）一起消费。传一个模式列表，每个块以
`(mode, payload)` 对的形式到达：

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def step(state):
    get_stream_writer()({"channel": "status", "stage": "halfway"})
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("step", step)
graph.add_edge(lg.START, "step")
graph.add_edge("step", lg.END)

for mode, payload in graph.compile().stream({"n": 0}, stream_mode=["custom", "values"]):
    print(mode, payload)
```

## 前端包会额外提供什么

LangGraph 的 React SDK 在同一条流上提供 `useStream`、`useExtension` 与 `useChannel`。本仓库不发布
JavaScript 包，因此浏览器端直接读取 HTTP 流（见[前端集成](frontend.md)），并按 `channel` 分发。

## 下一步

- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层接入 Studio 与对话界面
- [部署](deployment.md) — 构建与分发这个原生扩展
- [可观测性](observability.md) — 流模式、检查点历史，以及 Rust 侧的逐节点记录
