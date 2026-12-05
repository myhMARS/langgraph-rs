# 工作流与智能体

<p class="subtitle">六种编排形状，每种都是一个完整程序。</p>

几乎每张图都是这六种形状之一，而形状由一个问题决定：下一步由什么决定。固定顺序用边，分类用路由器，
彼此独立的子任务用扇出，子任务数量在运行时才确定用 `Send`，质量门槛用带评判者的循环，模型调用工具则用
智能体循环。下面每种形状都是一个独立完整程序，都由同一组原语搭成：节点、边与一个路由器。

## 六种形状一览

几种形状的差别在于扇出在哪里、循环在哪里，下图展示的正是这一点。紧随其后的表格给出每种形状回答的控制流
问题。

<figure class="dg">
--8<-- "snippets/diagrams/workflow-six-shapes.zh.svg"
<figcaption><strong>图 1。</strong>六种形状并排：链条没有分支，路由分支一次，并行化扇出后汇合，编排者-worker 在运行时扇出，最后两种的差别在于循环在等什么。</figcaption>
</figure>

从左到右、从上到下读这张图：链条是一条单一路径，所以每个节点都看到上一个节点的写入。路由在一个小规模
处理者集合前面放一个判断，且不再回头。并行化拆分、在同一个 super-step 里跑各分支、再汇合。
编排者-worker 看起来像并行化，但扇出由状态决定，所以工作任务的个数在图里根本看不见。评估者-优化者和
智能体都是循环，区别在出口：前者在分数过线时退出，后者在模型不再要工具时退出。

| 形状 | 回答的控制流问题 | 下一步由什么决定 |
|---|---|---|
| 提示链 | 这一步之后是什么 | 一条静态边 |
| 路由 | 这个输入归哪个处理者 | 读输入的路由器 |
| 并行化 | 什么可以同时跑 | 同一个节点发出的多条边 |
| 编排者-worker | 这个输入需要几个 worker | 返回 `Send` 的路由器 |
| 评估者-优化者 | 输出够不够好 | 读分数的路由器 |
| 智能体 | 模型是否还要工具 | 读最后一条消息的路由器 |

## 提示链

提示链是固定顺序，上一个节点的输出就是下一个节点的输入。它是推理成本最低的形状：两个节点、两个
super-step、两次写入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"text": "last_value"})
graph.add_node("clean", lambda state: {"text": state["text"].strip().lower()})
graph.add_node("shout", lambda state: {"text": state["text"] + "!"})
graph.add_edge(lg.START, "clean")
graph.add_edge("clean", "shout")
graph.add_edge("shout", lg.END)

print(graph.compile().invoke({"text": "  Hello  "}))     # {'text': 'hello!'}
```

当各步骤确实串行时，链条才值得用：先摘要、再翻译、最后排版。一旦某一步的输出并不被下一步需要，它就不再
合适，因为链条会毫无理由地把工作串行化。某一步的失败可恢复时，给它配[重试策略](fault-tolerance.md)。

## 路由

路由先对输入分类，再交给一个处理者。路由器读状态并返回一个键；`path_map` 声明允许的键，键不在表中时运行
失败，而不是悄悄结束。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "last_value", "reply": "last_value"})
graph.add_node("billing", lambda state: {"reply": "invoice"})
graph.add_node("tech", lambda state: {"reply": "docs"})
graph.add_conditional_edges(
    lg.START,
    lambda state: state["kind"],
    {"billing": "billing", "tech": "tech"},
)
graph.add_edge("billing", lg.END)
graph.add_edge("tech", lg.END)

print(graph.compile().invoke({"kind": "tech", "reply": ""}))   # {'kind': 'tech', 'reply': 'docs'}
```

生产环境里有两个细节值得注意。路由器每个 super-step 只运行一次，所以它必须便宜且纯粹。各处理者必须互斥：
一个能同时返回两个键的路由器就是扇出，也就是下一种形状。

## 并行化

子任务在构建期就已知时，用并行化扇出。从 `START` 出发的两条边把两个节点排进同一个 super-step，reducer
合并它们的写入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"hits": lambda left, right: left + right})
graph.add_node("a", lambda state: {"hits": ["a"]})
graph.add_node("b", lambda state: {"hits": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

print(sorted(graph.compile().invoke({"hits": []})["hits"]))    # ['a', 'b']
```

这里的 reducer 不是可选项。同一个 super-step 内对 `last_value` 通道的两次写入会抛 `InvalidUpdateError`，
这是防丢更新的护栏而不是缺陷：程序没有说明如何合并时，引擎拒绝替它挑一个赢家。

## 编排者-worker

编排者-worker 是"worker 数量在运行时才定"的并行化。路由器返回 `Send` 对象，每个 `Send` 携带工作任务的
完整输入，所以各 worker 在写入合并之前不共享状态。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "last_value", "results": lambda left, right: left + right})


def dispatch(state):
    return [lg.Send("work", {"item": item}) for item in state["items"]]


graph.add_node("work", lambda state: {"results": [state["item"] * 2]})
graph.add_conditional_edges(lg.START, dispatch, ["work"])
graph.add_edge("work", lg.END)

print(sorted(graph.compile().invoke({"items": [1, 2, 3], "results": []})["results"]))
# [2, 4, 6]
```

负载是工作任务的输入，而不是父状态的增量：dict 会作为状态到达，标量会作为标量到达，所以需要多个字段的
worker 应当收到一个 dict。每个 `Send` 都在同一个 super-step 里变成一个任务，因此扇出的代价与 worker 数量
无关，都是同样的一步；它们共同写入的通道必须有 reducer。

## 评估者-优化者

评估者-优化者是带质量闸门的循环：生成、评判，然后接受或再来一轮。闸门是读分数的路由器，递归上限只是
兜底，而不是出口。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value", "score": "last_value"})
graph.add_node(
    "write",
    lambda state: {"draft": state["draft"] + "x", "score": len(state["draft"]) + 1},
)
graph.add_edge(lg.START, "write")
graph.add_conditional_edges("write", lambda state: "write" if state["score"] < 3 else lg.END)

print(graph.compile().invoke({"draft": "", "score": 0}))      # {'draft': 'xxx', 'score': 3}
```

当生成器和评判者是两次不同调用时，每轮两个节点就是合适的粒度：评判者可以被重试、缓存或替换，而不必改动
生成器。循环条件属于状态，所以运行可以在闸门处被查询和恢复。

## 智能体循环

智能体循环是"下一步由模型的判断决定"的形状。模型作答、工具执行、模型再作答，直到模型不再要工具。

<figure class="dg">
--8<-- "snippets/diagrams/workflow-agent-loop.zh.svg"
<figcaption><strong>图 2。</strong>智能体循环：model 节点在作答与调用工具之间选择，tool 节点追加结果，model 之后的路由器是唯一出口。</figcaption>
</figure>

这张图有一个分支和一个环。`model` 写入的消息可能带 `tool_calls`；它之后的路由器在该列表非空时把运行送去
`tools`，为空时送去 `END`。`tools` 节点追加 tool 消息并把控制权交回 `model`，于是环是
`model → tools → model`。所有出口都要经过那个路由器，这也是循环不会失控的原因：不再要工具的模型就会结束
运行。

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages
from langgraph_rs.prebuilt import ToolNode


def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b


def model(state):
    if not any(message.type == "tool" for message in state["messages"]):
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "add", "args": {"a": 2, "b": 3}, "id": "c1"}
        ])]}
    return {"messages": [AIMessage(content="the sum is 5")]}


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("tools", ToolNode([add]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "tools" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("tools", "model")

out = graph.compile().invoke({"messages": [("user", "2+3?")]})
print([message.type for message in out["messages"]])           # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)                             # the sum is 5
```

`model` 函数是桩，程序因此不需要模型提供方也能运行；把它换成真实的 chat model 只改一个函数，边一条都不动。
加上 checkpointer，对话就能跨轮保留，这是[记忆](memory.md)的主题。

## 如何选择形状

这些形状可以组合：智能体可以放在某个路由分支里，链条可以以评估者-优化者收尾。要判断的是哪一方占据顶层
的控制流。

| 场景 | 形状 | 为什么不选邻近的形状 |
|---|---|---|
| 各步骤总是按同样顺序执行 | 提示链 | 路由会加一个没人做的判断 |
| 恰好一个处理者拥有该输入 | 路由 | 链条会把每个处理者都跑一遍 |
| 子任务固定且彼此独立 | 并行化 | 链条会把它们串行化 |
| 子任务数量来自输入 | 编排者-worker | 并行化无法表达可变的扇出 |
| 输出可以被评判并改进 | 评估者-优化者 | 链条没有回头路 |
| 下一步取决于工具结果 | 智能体 | 任何固定形状都要预判模型 |

## 每种形状的代价

几种形状的差别在于"输入变大时什么跟着变大"，这是两种形状都合适时的实用判据。

| 形状 | 延迟 | 随什么增长 | 失败面 |
|---|---|---|---|
| 提示链 | 各步骤之和 | 步骤数 | 任意一步，且重试会重复尾部 |
| 路由 | 一次分类加一个处理者 | 不增长 | 分类器的准确率 |
| 并行化 | 最慢的那条分支 | 最慢的那条分支 | reducer 无法裁决的合并冲突 |
| 编排者-worker | 最慢的 worker 加调度 | 输入规模 | 某个 worker 失败，以及全部结果的合并 |
| 评估者-优化者 | 轮数乘以每轮的一对节点 | 需要的轮数 | 永远不过线的评判者 |
| 智能体 | 工具轮数 | 对话长度 | 永不停歇地要工具的循环 |

## 常见陷阱

| 陷阱 | 症状 | 处理方式 |
|---|---|---|
| 链条里某一步不需要上一步的输出 | 延迟等于互不相关调用之和 | 把链条拆成扇出 |
| 路由器的键互相重叠 | 两个处理者都运行，写入互相冲突 | 让处理者互斥，或改成带 reducer 的扇出 |
| 并行分支写 `last_value` | 运行时抛 `InvalidUpdateError` | 给通道声明 reducer |
| `Send` 负载少了 worker 要读的字段 | worker 内部抛 `KeyError`，每个任务一次 | 把 worker 需要的完整输入都发过去 |
| 评估循环的评判者永远不否决草稿 | 运行直到递归上限才结束 | 让分数从草稿可达 |
| 智能体循环没有工具调用检查 | 模型被无限次调用 | 按最后一条消息的 `tool_calls` 路由 |

## 下一步

- [概览](../examples/index.md) —
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
- [通道与 reducer](../examples/channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
