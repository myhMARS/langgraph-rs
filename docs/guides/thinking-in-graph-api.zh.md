# 用 Graph API 思考

<p class="subtitle">决定一张图可读性的五个选择。</p>

写图之前有四个决定，它们决定了后面代码的样子：状态是什么、节点多大、控制怎么走、持久化放在哪。
一开始想清楚，第十个功能上线后这张图仍然可读。

## 五个决定的先后顺序

每个决定都会约束下一个，所以顺序比单个选择更重要。

```mermaid
flowchart TB
    d1["1. 哪些数据必须<br/>跨步骤存活"] --> d2["2. 一个节点<br/>一个决定"]
    d2 --> d3["3. 边是静态的，<br/>路由是动态的"]
    d3 --> d4["4. 持久化：<br/>按图决定"]
    d4 --> d5["5. 组合：<br/>用子图"]
    d5 --> code["开始写图"]
```

## 1. 从状态出发，而不是从节点出发

先把通道写下来 —— 那些必须在步骤之间活下来的数据。节点于是就是一个函数：从状态的一个切片到一次写入。

```python
import langgraph_rs as lg

state = {
    "question": "last_value",     # 写一次，到处读
    "sources": lambda a, b: a + b,  # 由并行的检索器追加
    "answer": "last_value",       # 最后写一次
}
graph = lg.StateGraph(state)
graph.add_node("retrieve", lambda value: {"sources": ["doc-1"]})
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

print(sorted(graph.compile().get_graph().nodes))
# ['__end__', '__start__', 'retrieve']
```

如果两个节点在同一个 super-step 里写同一个通道，那个通道就需要 reducer —— 现在就定下来，比以后遇到
`InvalidUpdateError` 便宜得多。

**经验法则：** 通道是"两个不同节点都在意"的东西。只有一个节点碰的数据属于该节点的局部变量，不属于状态。

## 2. 节点大小：一个节点一个决定

一个节点应该只做一件可用一句话说清的事（"检索"、"给文档打分"、"调用模型"）。这让重试有意义 ——
重试策略会重跑整个节点，所以一个既调付费接口又写文件的节点，重试时会重复干活。

**经验法则：** 需要多句 docstring 的节点应当拆分。

## 3. 边是静态的，路由是动态的

下一步固定时用边，依赖状态时用路由器。用 `Command` 应该是个有意的选择：当"写状态"和"跳转"是同一个决定时
（"这份文档不相关，回到打分"）才用它。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"tries": "last_value", "done": "last_value"})
graph.add_node("work", lambda state: {"tries": state["tries"] + 1})
graph.add_node("give_up", lambda state: {"done": True})
graph.add_edge(lg.START, "work")
graph.add_conditional_edges(
    "work",
    lambda state: "give_up" if state["tries"] >= 2 else "work",
    {"work": "work", "give_up": "give_up"},
)
graph.add_edge("give_up", lg.END)

print(graph.compile().invoke({"tries": 0, "done": False}))   # {'tries': 2, 'done': True}
```

循环是正常的；一个只能回到自己的路由器需要一个最终会失败的条件，以及递归上限作为兜底。

## 4. 持久化：按图决定，不按节点决定

运行需要可恢复、可查询、可中断时，编译时配 checkpointer；图是纯函数时不配。以后再加它，节点一行都不用改 ——
状态还是那个状态，只是被写了下来。

```python
import langgraph_rs as lg

def build(checkpointer=None):
    graph = lg.StateGraph({"n": "last_value"})
    graph.add_node("bump", lambda state: {"n": state["n"] + 1})
    graph.add_edge(lg.START, "bump")
    graph.add_edge("bump", lg.END)
    return graph.compile(checkpointer=checkpointer)

pure = build()
config = {"configurable": {"thread_id": "t1"}}
saved = build(lg.InMemorySaver())

print(pure.invoke({"n": 0})["n"])                      # 1
print(saved.invoke({"n": 0}, config)["n"])             # 1
print(saved.get_state(config).values)                  # {'n': 1}
```

## 5. 子图是组合的边界

当一个子流程需要自己的状态（不同的 schema、自己的检查点、自己的复用），把它编译成图并当作节点加进去。不要把
它摊平进父图的通道 —— 图变得无法阅读就是这么来的。

## 写代码前过一遍

- [ ] 通道列出来了，每个都有归属或 reducer。
- [ ] 每个节点都有一句话的职责。
- [ ] 每个分支要么是边（静态）、要么是路由器（动态），并且每个循环都能结束。
- [ ] 任务数量动态时，扇出用 `Send`。
- [ ] checkpointer 的决定只做一次，在 `compile()` 那里。
- [ ] 任何被复用的东西都是子图，而不是拷贝。

## 下一步

- [Graph API](graph-api/index.md) — 把工作流建模为状态、节点与边
- [Graph API 建设清单](graph-api/checklist.md) — 一张能跑的图需要的决定，做成清单
- [定义与更新状态](graph-api/state.md) — 声明通道、reducer、消息与 schema 分层
