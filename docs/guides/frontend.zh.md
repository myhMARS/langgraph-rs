# 前端集成

<p class="subtitle">用户界面订阅的流模式。</p>

用户界面需要图提供四件事：当前跑到哪一步、token 是否在实时产出、节点想上报的进度、以及最终状态。运行时把
这四件事都做成流模式，所以前端消费的是 `stream` 或 `stream_events`，而不是另一套协议。

## 浏览器订阅什么

界面只读一条流，然后按块类型分派：状态用于渲染历史，token 用于对话，`custom` 用于进度，而带 `__interrupt__`
的 `values` 块用于弹出审批。

```mermaid
flowchart LR
    engine["运行中的图"] --> stream["一条 HTTP 流"]
    stream --> ui{"块类型"}
    ui -->|values| history["渲染状态"]
    ui -->|messages| chat["追加 token"]
    ui -->|custom| progress["显示进度"]
    ui -->|"带 __interrupt__ 的 values"| prompt["询问用户"]
```

## 每个流模式对应界面的什么

| 界面元素 | 流模式 | 载荷 |
|---|---|---|
| 步骤指示器 | `tasks` | 任务开始与结束，带节点名 |
| 对话文本 | `messages` | 模型产出的增量块 |
| 进度提示 | `custom` | 节点写什么就是什么 |
| 最终状态 | `values` | 每个 super-step 之后的状态 |
| 审批提示 | `values` 块上的 `interrupts` | `Interrupt` 载荷 |

## 从节点上报进度

`get_stream_writer()` 返回绑定到当前运行的写入器；写进去的内容会在节点仍在运行时以 `custom` 块出现。

```python
import langgraph_rs as lg
from langgraph_rs.runtime import get_stream_writer

def retrieve(state):
    writer = get_stream_writer()
    writer({"stage": "searching", "query": state["query"]})
    return {"documents": ["doc-1"]}

graph = lg.StateGraph({"query": "last_value", "documents": "last_value"})
graph.add_node("retrieve", retrieve)
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

app = graph.compile()
print(list(app.stream({"query": "rust", "documents": []}, stream_mode="custom")))
# [{'stage': 'searching', 'query': 'rust'}]
print(app.invoke({"query": "rust", "documents": []})["documents"])   # ['doc-1']
```

## 步骤状态

`stream_mode="tasks"` 为每个任务报一次开始与一次结束，这正是进度列表需要的东西。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="tasks"):
    print(chunk["name"], "error" in chunk, "result" in chunk)
```

每个块都带 `name`；开始时有 `input`/`triggers`，结束时有 `result`/`error`。

## 用类型化投影代替原始块

`stream_events` 把同一次运行给出为投影，这通常才是组件订阅的对象：`run.messages` 取对话，
`run.values` 取状态，配了 transformer 时还有 `run.tool_calls`（见[事件流](event-streaming.md)）。

## 调用已部署的图

`RemoteGraph` 调用的是运行在 LangGraph Server API 后面的图，因此前端在两种情况下可以用同一套客户端：

```python { .docs-fragment }
from langgraph_rs.pregel.remote import RemoteGraph

graph = RemoteGraph("assistant", url="http://127.0.0.1:8000")
```

它需要一个讲这套协议的服务端；扩展本身不提供。要自己把图服务起来，见[本地运行一个服务](local-server.md)，
并保持客户端期待的请求与响应形状。

## 下一步

- [自定义流通道](custom-stream-channels.md) — 不进入状态、直接送往界面的进度与部分结果
- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层接入 Studio 与对话界面
- [部署](deployment.md) — 构建与分发这个原生扩展
