# 运行本地服务器

<p class="subtitle">在没有内置服务器的情况下用 HTTP 暴露编译后的图。</p>

`langgraph_rs` 不提供服务器。编译后的图就是一个可调用对象，用 HTTP 暴露它，只需一个读取请求体、构造配置、
调用图的处理函数。运行时因此保持精简，部署形态成为选择而不是内置。

## 一次请求，一次运行

一次请求给出输入与线程标识。处理函数把线程标识变成运行配置，用它调用图，并把结果状态以 JSON 写回。

<figure class="dg">
--8<-- "snippets/diagrams/server-request-flow.zh.svg"
<figcaption><strong>图 1。</strong>每次运行一次 HTTP 请求：请求体携带输入与 thread id，处理函数构造配置，图读写该线程的检查点，响应携带状态或中断载荷。</figcaption>
</figure>

从左往右读这张图：客户端持有 thread id 并在每次请求时发送，因为它是把两次请求绑到同一次运行的唯一依据。
处理函数自身不做图相关的工作 —— 它只把 JSON 翻译成配置，再翻译回来。检查点是唯一记得任何东西的组件，而恢复
是同一线程上的第二次请求，而不是第二个端点。

## 处理函数

应用逻辑就是一个函数，这让它不依赖套接字也能测试。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"prompt": "last_value", "answer": "last_value"})
graph.add_node("answer", lambda state: {"answer": state["prompt"] + "!"})
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload.get("thread_id", "local")}}
    if "resume" in payload:
        result = app.invoke(lg.Command(resume=payload["resume"]), config)
    else:
        result = app.invoke({"prompt": payload["prompt"], "answer": ""}, config)
    return {key: value for key, value in result.items() if key != "__interrupt__"}


print(handle({"prompt": "why", "thread_id": "http-1"}))     # {'answer': 'why!', 'prompt': 'why'}
```

`BaseHTTPRequestHandler` 足以把这个函数放到端口后面。下面的类可以直接运行：服务器绑定到临时端口，因此块可以
执行完毕并退出。

```python
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

import langgraph_rs as lg

graph = lg.StateGraph({"prompt": "last_value", "answer": "last_value"})
graph.add_node("answer", lambda state: {"answer": state["prompt"] + "!"})
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload.get("thread_id", "local")}}
    if "resume" in payload:
        result = app.invoke(lg.Command(resume=payload["resume"]), config)
    else:
        result = app.invoke({"prompt": payload["prompt"], "answer": ""}, config)
    return {key: value for key, value in result.items() if key != "__interrupt__"}


class GraphHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length) or b"{}")
        try:
            body = json.dumps(handle(payload)).encode()
            status = 200
        except ValueError as error:
            body = json.dumps({"error": str(error)}).encode()
            status = 400
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


server = HTTPServer(("127.0.0.1", 0), GraphHandler)
print("listening on", server.server_address[1])
server.server_close()
```

在真实进程里，最后三行换成 `HTTPServer(("127.0.0.1", 8000), GraphHandler).serve_forever()`。同一个模块里的
`ThreadingHTTPServer` 可以并发处理请求；每次请求仍然执行自己的图调用。

## 请求与响应的形状

| 字段 | 方向 | 含义 |
|---|---|---|
| `prompt` | 请求 | 节点读取的通道 |
| `thread_id` | 请求 | 本次运行读写的线程；配了 checkpointer 时必需 |
| `resume` | 请求 | 暂停的 `interrupt()` 的答案；出现该字段即走恢复路径 |
| `answer` | 响应 | 运行结束后的状态，按通道给出 |
| `error` | 响应 | 4xx 响应的消息，由处理函数生成 |

中断载荷需要做一个决定。`json.dumps` 无法序列化 `Interrupt` 对象，因此处理函数把自己需要的字段投影进响应
—— `value`、`node` 与 `id`。渲染审批提示的界面需要 `value`；稍后要恢复的客户端需要它已经持有的 thread id。

## 跨请求暂停

调用 `interrupt()` 的图返回中断而不是最终状态，恢复则是同一线程上的第二次请求。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())


def handle(payload):
    config = {"configurable": {"thread_id": payload["thread_id"]}}
    if "resume" in payload:
        return app.invoke(lg.Command(resume=payload["resume"]), config)
    return app.invoke({"answer": None}, config)


paused = handle({"thread_id": "http-2"})
print(paused["__interrupt__"][0].value)          # approve?
print(handle({"thread_id": "http-2", "resume": "yes"}))     # {'answer': 'yes'}
```

第二次调用没有携带新输入：检查点保存着状态，`Command(resume=...)` 提供暂停节点等待的值。没有 checkpointer 时，
第二次请求会开始一次新运行并再次暂停。

## 无响应时查什么

| 现象 | 可能原因 | 检查位置 |
|---|---|---|
| 连接被拒绝 | 没有绑定到端口 | `HTTPServer(...)` 那一行与打印出的端口 |
| 请求挂住 | 图卡在节点上，而不是 HTTP 上 | 节点的超时策略，或从另一个线程发起 drain |
| 400 且提到 checkpointer | 配置里没有 `thread_id` | 请求体与 `handle` |
| 200 但响应体为空 | 处理函数没有写 `Content-Length` | 响应头 |
| 第二次请求从头开始 | `thread_id` 不同，或没有 saver | 配置与 `app.checkpointer` |
| 连接直接断开、日志里有回溯 | 节点抛错而处理函数没有捕获 | 在 `app.invoke` 外包裹并返回 5xx |
| 一次只能处理一个请求 | `HTTPServer` 是单线程的 | 改用 `ThreadingHTTPServer`，或每个 worker 一个进程 |

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 每个请求都编译一次图 | 每次调用都重新校验接线 | 在启动时构建并编译 |
| 完全信任请求体 | 缺少通道会在运行时变成 `InvalidUpdateError` | 调用图之前校验字段 |
| 直接返回中断对象 | `json.dumps` 抛 `TypeError` | 投影 `value`、`node` 与 `id` |
| 没有 checkpointer 就对外服务 | 暂停无法恢复 | 编译时配 saver |
| 所有客户端共用一个 thread id | 两个用户互相恢复对方的运行 | 每个会话一个 thread id |
| 把所有异常都当成 500 | 客户端错误看起来像服务端故障 | 校验错误映射到 4xx |

## 下一步

- [部署](deployment.md) — 构建并分发原生扩展
- [可观测性](observability.md) — 流模式、检查点历史与 Rust 侧的逐节点记录
- [向前兼容](backward-compatibility.md) — 部署新版本的图而不打断暂停中的线程
