# 前端集成

<p class="subtitle">用户界面订阅的流模式。</p>

用户界面需要从图里得到四样东西：用于渲染对话记录的状态、随生成到达的文本、节点想上报的进度，以及运行暂停时的
提示。运行时把这四样都作为流模式暴露出来，因此前端只是一个流的消费者，而不是第二套协议。

## 界面、服务器与图

三跳，每一跳只负责一件事：浏览器渲染，应用的 HTTP 层转发，图负责产出。

<figure class="dg">
--8<-- "snippets/diagrams/front-ui-graph.zh.svg"
<figcaption><strong>图 1。</strong>浏览器从应用的 HTTP 层读取一个流，该层转发编译后的图产出的数据块，并保留 thread id，使后续请求能恢复同一次运行。</figcaption>
</figure>

运行时提供数据块与暂停，不提供套接字。`stream()` 收集一次运行的数据块，`stream_live()` 在引擎产出的同时逐个
推送，由 HTTP 层决定把它变成服务端推送事件、分块响应还是 WebSocket。thread id 是浏览器唯一必须保存的状态：
它让后续请求成为恢复，而不是一段新对话。

## 每种模式给界面什么

| 界面元素 | 流模式 | 载荷 |
|---|---|---|
| 对话记录 | `values` | 每个 super-step 之后合并的状态 |
| 逐节点细节 | `updates` | 某个节点的写入 |
| 助手文本 | `messages` | 生成过程中的模型数据块 |
| 进度提示 | `custom` | 节点写入的任意内容 |
| 步骤指示 | `tasks` | 任务开始与结束，带节点名 |
| 审批提示 | `values` 或 `updates` | 携带 `__interrupt__` 的数据块 |
| 工具活动 | `tools` | 工具开始、输出增量、结束、错误 |

可以一次请求多个模式；此时流产出 `(mode, chunk)` 对，这正是浏览器里的分发器需要的形状。

## 节点发出的自定义进度

`get_stream_writer()` 返回绑定到当前运行的写入器。通过它写入的内容会在节点仍在执行时以 `custom` 数据块出现，
较长的检索步骤据此上报自己在做什么。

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
# [{'query': 'rust', 'stage': 'searching'}]
print(app.invoke({"query": "rust", "documents": []})["documents"])   # ['doc-1']
```

写入器只在节点内部有效。在节点之外调用会抛出
`RuntimeError: custom() can only be called from inside a running graph node`。

## 步骤状态

`tasks` 为每个任务报告开始与结束，这正是进度列表需要的。开始携带节点名、输入与触发条件；结束携带结果、错误与
中断。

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
    print(chunk["name"], "result" in chunk, "error" in chunk)
# a False False
# a True True
# b False False
# b True True
```

每一对里的第一行是开始，第二行是结束；渲染转圈状态的界面依据这一对是否闭合，而不是依据节点名。

## 审批提示

节点调用 `interrupt()` 时，这次运行最后一个 `values` 数据块会带上 `__interrupt__` 键，其值是 `Interrupt` 对象的
元组。这就是渲染审批控件的信号。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "ui-1"}}

for chunk in app.stream({"answer": None}, config, stream_mode="values"):
    print(sorted(chunk))          # ['answer']，然后 ['__interrupt__', 'answer']

prompt = app.invoke({"answer": None}, config)["__interrupt__"][0]
print(prompt.value, prompt.id)     # approve? <一个稳定的 id>
```

`id` 对同一个中断是稳定的，客户端可以据此给答案编号：`Command(resume={id: value})` 是被接受的，一次暂停在
多个中断上的运行因此可以逐个回答。恢复是同一条线程上的第二次请求。

## 类型化投影

`stream_events` 是同一运行的类型化表达，用投影代替原始数据块。`run.values` 读起来像一份实时的状态列表，
`run.interrupted` 在运行暂停后变为 true，`run.interrupts` 保存载荷。

```python
import langgraph_rs as lg
from langgraph_rs.stream import TasksTransformer

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
run = app.stream_events({"n": 0})
print(list(run.values))        # [{'n': 0}, {'n': 1}]
print(run.output)              # {'n': 1}

detailed = app.stream_events({"n": 0}, transformers=[TasksTransformer])
print(sorted(detailed.extensions))       # values, messages, lifecycle, subgraphs, tasks
for task in detailed.extensions["tasks"]:
    print(task["name"], "result" in task)
```

`values`、`messages`、`lifecycle` 与 `subgraphs` 默认注册；捕获类投影 —— `updates`、`custom`、`tasks`、
`checkpoints`、`debug` —— 需要通过 `transformers=` 开启，并出现在 `run.extensions` 下。节点不产出模型数据块
时，`run.messages` 是空的。

## 界面仍要自己做的事

- **选择线上格式。** 运行时把数据块推给回调，把它变成 SSE 或 WebSocket 是应用的代码
  （[运行本地服务器](local-server.md)）。
- **保存 thread id。** 刷新时丢掉它，就等于开始一段新对话，暂停的运行无法恢复。
- **投影中断。** 标准编码器无法序列化 `Interrupt`；发送 `value`、`id` 与 `node`。
- **处理关闭的流。** 断开连接会关闭生成器，运行在下一个边界被 drain（[协作式停止](cooperative-stop.md)）。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 把 `values` 当增量渲染 | 每个数据块都是完整状态，对话记录会重复 | 与上一个数据块做差 |
| 等一个沉默的图给出 `messages` 数据块 | 什么也等不到 | 状态用 `values`，只在模型会流式输出时用 `messages` |
| 把 `__interrupt__` 当成通道 | 它是 `Interrupt` 的元组，不是通道 | 读取后渲染前移除 |
| 每个浏览器标签页共用一个 thread id | 两个标签页互相恢复对方 | 每个会话一个 thread id |
| 把中断对象直接发到线上 | 编码时抛 `TypeError` | 发送 `value`、`id` 与 `node` |
| 忽略模式前缀 | 多模式流产出的是元组 | 按 `(mode, chunk)` 分发 |

## 下一步

- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层与 Studio 及聊天界面集成
- [Functional API](functional-api.md) — 用持久化、中断与流式包装普通函数
- [异步](async.md) — 等待异步节点、并发执行 superstep，并安全取消
