# 本地运行一个服务

<p class="subtitle">不自带服务端时，如何通过 HTTP 暴露一张已编译的图。</p>

`langgraph_rs` 不自带服务端：编译好的图就是一个可调用对象，用标准库几行代码就能通过 HTTP 暴露。这让运行时
保持轻量，也让部署形态成为一种选择，而不是内置约束。

## 一个请求，一次运行

handler 读取请求体、调用图，再把结果状态写回。运行如果暂停了，返回的是中断载荷。

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant Handler as Handler
    participant Graph as 图
    Client->>Handler: POST message 与 thread_id
    Handler->>Graph: 带线程配置调用 invoke
    alt 运行结束
        Graph-->>Handler: 最终状态
        Handler-->>Client: 200 与状态
    else 节点中断
        Graph-->>Handler: 中断载荷
        Handler-->>Client: 200 与载荷
        Client->>Handler: POST 恢复答案
        Handler->>Graph: 调用 Command resume
        Graph-->>Handler: 最终状态
        Handler-->>Client: 200 与状态
    end
```

## 用 HTTP 暴露一张图

一个本地端点用 `BaseHTTPRequestHandler` 就够了：读 JSON 请求体、调用 `invoke`、把状态写回。

```python
import json
from http.server import BaseHTTPRequestHandler

import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("increment", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)
app = graph.compile()


class GraphHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length) or b"{}")
        body = json.dumps(app.invoke(payload)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()
```

启动服务再加两行：

```python { .docs-fragment }
from http.server import HTTPServer

HTTPServer(("127.0.0.1", 8000), GraphHandler).serve_forever()
```

## 本地服务要注意的几点

- **只编译一次。** 在导入时构建图，不要每个请求都编译：每次编译都会重新打开 checkpointer，白费工作。
- **传 thread id。** 配了 checkpointer 时，每个请求都要带 `{"configurable": {"thread_id": ...}}`，否则
  从零开始；没有 checkpointer 时，`interrupt()` 无处恢复。
- **一个请求一个线程。** 标准库的 `ThreadingHTTPServer` 可以处理并发请求；引擎本身每次调用跑一张图。
- **在边界校验。** 引擎用异常报告坏输入（`InvalidUpdateError`、`ValueError`），在 handler 里把它们翻译成
  4xx，而不是让异常逃逸出去。

## 跨请求的暂停

调用 `interrupt()` 的图返回的是载荷而不是最终状态；客户端通过提交 `Command(resume=...)` 继续。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "http-1"}}

paused = app.invoke({"answer": None}, config)
print(paused["__interrupt__"][0].value)      # approve?
print(app.invoke(lg.Command(resume="yes"), config))     # {'answer': 'yes'}
```

同一个 handler 同时服务这两次调用：恢复请求在请求体里带 `{"resume": "yes"}`，由 handler 转成
`Command(resume=...)`。

## 下一步

- [应用结构](application-structure.md) — 托管一张图的项目该怎么分层
- [测试](testing.md) — 测试节点、整图、检查点、中断与失败路径
- [向前兼容](backward-compatibility.md) — 在不打断暂停线程的前提下上线新的图版本
