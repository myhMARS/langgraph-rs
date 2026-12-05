# Studio 与 Agent Chat UI

<p class="subtitle">通过 HTTP 层与 Studio 及聊天界面集成。</p>

LangSmith Studio 与 Agent Chat UI 是 LangGraph Server API 的前端：**assistant** 指明要运行的图，
**thread** 承载对话，**run** 流式输出结果。本仓库既不带这个服务器，也不带 Studio 插件，因此集成点是前端与
编译后的图之间的那层 HTTP。

## 本仓库到哪里为止

图与那个 API 的客户端在这里，两个前端所连接的服务器不在这里。

<figure class="dg">
--8<-- "snippets/diagrams/studio-boundary.zh.svg"
<figcaption><strong>图 1。</strong>本仓库到哪里为止、应用从哪里开始：交付的是编译后的图与一个客户端，而实现 LangGraph Server API 的 HTTP 服务器与前端本身都不在其中。</figcaption>
</figure>

从左往右读这张图：左栏是部署从包里得到的东西 —— 一个可运行的图和一个 Python 客户端。右栏是应用要写的东西
—— 实现该 API 的服务器，以及消费它的前端。边界是线上协议而不是插件：任何能回答客户端调用的服务器都是兼容的，
而这个包的任何部分都不会向 Studio 注册自己。

## 前端期望什么

Studio 会话或聊天界面围绕三个对象工作，服务器必须提供全部三者。

| 对象 | 承载什么 | 由谁提供 |
|---|---|---|
| Assistant | 服务器能够运行的图，用 id 寻址 | 应用；本包没有注册表 |
| Thread | 一段对话：thread id、它的状态与历史 | 应用，由检查点支撑 |
| Run | assistant 在线程上的一次执行，流式返回 | 应用，由 `stream` 或 `stream_live` 支撑 |
| 流事件 | `values`、`updates`、`messages`、`custom`、`tasks` 等 | 运行时产出，服务器转发 |

这张表里运行时那一侧是存在的：界面订阅的每个模式都是 `StreamMode`，暂停的运行是一个检查点加一个
`Interrupt`。assistant 注册表与线程端点属于应用代码。

## 客户端一侧：RemoteGraph

`langgraph_rs.pregel.remote.RemoteGraph` 是这个 API 的客户端一半。它通过 `langgraph_sdk` 调用部署，
因此已经跑在兼容服务器后面的图可以从 Python 使用。

```python
from langgraph_rs.pregel.remote import RemoteGraph

# `langgraph_sdk` 是可选依赖。注入客户端正是测试套件驱动这个类的方式，
# 也是在没有安装 SDK 时唯一可运行的形式。
remote = RemoteGraph("assistant", client=object(), sync_client=object())
print(remote.assistant_id)      # 被要求运行的图
print(remote.name)
```

图前面已经有了部署时，同一个对象接收 URL 并自行创建两个客户端。SDK 是可选依赖，因此这里对构造做了保护。

```python
from langgraph_rs.pregel.remote import RemoteGraph

try:
    remote = RemoteGraph("assistant", url="http://127.0.0.1:8123")
    print(remote.assistant_id)
except ImportError as error:
    print(error)      # langgraph_sdk is not installed
```

它发出的调用与 SDK 一一对应。`stream` 与 `invoke` 用 thread id、assistant id、输入、模式列表与上下文构造
运行请求，并把结果读成 SDK 的流片段；`get_state`、`update_state` 与 `bulk_update_state` 走 SDK 的线程端点，
在给出检查点 id 时一并带上。流片段的名字编码了模式与检查点命名空间，某个数据块归属于哪个子图由此判断。

## 兼容服务器要回答什么

客户端发出的调用很少，而且很具体。能回答这些调用的服务器就与 `RemoteGraph` 兼容，也与使用同一 API 的前端兼容。

| 客户端调用 | 服务器做什么 | 随请求带什么 |
|---|---|---|
| `runs.stream` | 在线程上为 assistant 启动一次运行并流式返回片段 | 输入、模式列表、上下文与子图开关 |
| 带检查点 id 的 `runs.stream` | 从该检查点恢复运行 | thread id 与检查点 id 一起选定状态 |
| `threads.get_state` | 返回线程的状态、待执行任务与中断 | 需要过去某个状态时给检查点 id |
| `threads.get_history` | 返回线程的检查点，最新在前 | 过滤器、`before` 游标与条数上限 |
| `threads.update_state` | 以节点的方式写入值 | 值、可选的节点名与检查点 id |
| `threads.bulk_update_state` | 一次应用多个 superstep 组 | 按顺序给出这些组 |

流片段的名字携带模式；在子图内产出的数据块在模式之后带上检查点命名空间，界面据此把数据块归属到嵌套的图。

## 没有提供的部分

- 没有 `langgraph dev` 这类命令，也没有 `langgraph.json` 的处理；仓库里没有用于托管图的 CLI。
- 没有 Studio 插件、没有打包，也没有 assistant 注册表。在服务器存在之前，Studio 找不到可连接的目标。
- 没有 LangSmith 客户端，也没有跟踪导出器（[可观测性](observability.md)）。
- 服务端没有鉴权、限流与 SSE 分帧；[运行本地服务器](local-server.md) 里的标准库处理函数展示的是形状，不是
  生产服务器。
- 客户端就是客户端：`RemoteGraph` 不会启动服务器、不会导入图，也不会注册任何东西。

## 让一张图可达

1. **确定 assistant id。** 部署服务的每张图一个 id；客户端在每次运行时传入。
2. **把 thread id 映射到检查点线程。** API 的线程就是运行时的线程，因此下一次请求用同一个 id 时，暂停的运行
   得以恢复。
3. **按客户端的形状转发流片段。** 每个数据块发一个事件，用模式命名；子图数据块在名字里带上命名空间。
4. **暴露中断载荷。** 暂停的运行返回载荷，恢复请求把它作为 `Command(resume=...)` 带回。
5. **用客户端验证。** 让 `RemoteGraph` 连上服务器是最省事的兼容性测试，它走的正是 Studio 走的调用。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 期望 Studio 自己运行图 | 什么也没注册，也没有服务器应答 | 先托管图，再让 Studio 连过去 |
| assistant id 后面没有图 | 第一次运行就在服务器侧失败 | 一个 id 对应一张图，显式映射 |
| 每个请求都新建线程 | 每次运行都开始一段新对话 | 把 thread id 与会话保存在一起 |
| 转发数据块时不带模式名 | 客户端无法分发事件 | 每个片段按其模式命名 |
| 假定 `langgraph_sdk` 已安装 | 用 `url=` 构造会抛 `ImportError` | 声明依赖，或注入客户端 |
| 把 SDK 当成线上协议规范 | 会凭空发明未记录的服务器行为 | 用 `RemoteGraph` 测试，它就是客户端一半 |

## 下一步

- [Functional API](functional-api.md) — 用持久化、中断与流式包装普通函数
- [异步](async.md) — 等待异步节点、并发执行 superstep，并安全取消
- [用 Graph API 思考](thinking-in-graph-api.md) — 决定一张图可读性的五个选择
