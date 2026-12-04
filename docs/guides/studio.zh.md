# Studio 与 Agent Chat UI

<p class="subtitle">通过 HTTP 层接入 Studio 与对话界面。</p>

LangSmith Studio 与 Agent Chat UI 是讲 LangGraph Server API 的前端。本扩展既不提供这个服务端，也没有
Studio 插件，所以集成点就是任何客户端都会需要的那个 HTTP 层（见[本地运行一个服务](local-server.md)）。

## 集成关系的形状

Studio 与对话前端讲的是 LangGraph Server API；本包提供图，中间的 HTTP 层属于应用自己。

```mermaid
flowchart LR
    ui["Studio 或对话界面"] -->|"LangGraph Server API"| server["HTTP 服务端<br/>由应用实现"]
    server -->|invoke / stream| engine["一张已编译的图"]
    engine --> server
    server -->|"JSON 状态或 SSE 流"| ui
    remote["RemoteGraph"] -.->|同一套 API| server
```

## 对话界面需要图提供什么

对话界面订阅三件事：

| 需求 | 流模式 |
|---|---|
| 助手文本的实时产出 | `messages` |
| 渲染历史所需的状态 | `values` |
| 审批步骤 | 携带 `__interrupt__` 的 `values` 块 |

面向这个场景的图与[工作流与智能体](workflows-and-agents.md)里的智能体同形：模型节点、工具节点，以及一条
回到模型的条件边。

## 端点契约

对话客户端发一条消息并读取流；只要客户端与 handler 一致，传输形状属于应用自己的决定。handler 至少要：

1. 接受 `{"messages": [...], "thread_id": "..."}`。
2. 调用 `stream(..., stream_mode=["messages", "values"])` 并转发每个块。
3. 用 `invoke(Command(resume=...), config)` 处理恢复请求。

图那一侧由本库负责，传输格式属于应用自己的选择。

## 如果已经在跑 LangGraph Server

`RemoteGraph` 面向那套 API，因此 Studio 或对话界面的部署可以从 Python 用同样的调用消费：

```python { .docs-fragment }
from langgraph_rs.pregel.remote import RemoteGraph

graph = RemoteGraph("assistant", url="http://127.0.0.1:8123")
```

`RemoteGraph` 不启动服务端，也不向 Studio 注册任何东西。它是客户端。

## 没有提供的部分

- 没有 `langgraph dev` 这类命令；本仓库的 CLI 不属于这个包。
- 没有 Studio 专用元数据，也没有 LangSmith 追踪客户端。
- `messages` 流模式发出的是模型增量块；要逐 token 输出的界面，需要图里的模型真的在流式产出。

## 下一步

- [应用结构](application-structure.md) — 托管一张图的项目该怎么分层
- [测试](testing.md) — 测试节点、整图、检查点、中断与失败路径
- [本地运行一个服务](local-server.md) — 不自带服务端时，如何通过 HTTP 暴露一张已编译的图
