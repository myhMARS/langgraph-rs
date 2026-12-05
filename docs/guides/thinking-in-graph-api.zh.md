# 用 Graph API 思考

<p class="subtitle">决定一张图可读性的五个选择。</p>

一张图在写之前就已经被决定了。状态是什么、节点多大、控制怎么走、持久化放在哪、组合边界划在哪里 ——
这五个选择几乎决定了成品代码读起来是什么样子。下面的顺序就是它们相互约束的顺序，因为后一个选择通常无法
修补前一个。本页是这个顺序的观点版；[Graph API 建设清单](graph-api/checklist.md)是同一套材料的清单版。

## 五个决定的先后顺序

每个决定都会收窄下一个决定的范围，所以顺序比任何单个答案都重要。下图是这条路径，后面的小节是每一步的
理由。

<figure class="dg">
--8<-- "snippets/diagrams/think-decision-path.zh.svg"
<figcaption><strong>图 1。</strong>决定路径：先说状态，再定节点大小，然后控制流、持久化、组合边界 —— 这五步之后才开始写图。</figcaption>
</figure>

按顺序读这张图：状态最先定，因为它决定每个节点能看到什么。节点大小随后定，因为节点就是把状态的一个切片
变成一次写入。控制流排第三，因为边的形状是通道边界的后果。持久化排第四，因为它是整张图的属性，而不是某个
节点的属性。组合排最后，因为只有在父图的状态和边都稳定之后，子图才值得引入。第六个框是代码，而它是整个
序列里最便宜的一环。

## 1. 从状态出发，而不是从节点出发

状态是一组在步骤之间存活下来的通道。先把通道写下来，后面的设计就变成填空题：节点变成"状态切片到写入"的
函数，边则变成"哪次写入使能了哪次读取"的陈述。

```python
import langgraph_rs as lg

state = {
    "question": "last_value",          # 写一次，到处读
    "sources": lambda a, b: a + b,     # 由并行的检索器追加
    "answer": "last_value",            # 最后写一次
}
graph = lg.StateGraph(state)
graph.add_node("retrieve", lambda value: {"sources": ["doc-1"]})
graph.add_edge(lg.START, "retrieve")
graph.add_edge("retrieve", lg.END)

print(sorted(graph.compile().get_graph().nodes))
# ['__end__', '__start__', 'retrieve']
```

选择通道策略属于设计决定，而不是细节。同一个 super-step 里可能被两个节点写入的通道需要 reducer；会被覆盖
的通道用 `last_value`；只有一个节点碰的通道根本不该是通道。

**经验法则：** 通道是"两个不同节点都在意"的东西。只有一个节点碰的数据属于该节点的局部变量。

## 2. 节点大小：一个节点一个决定

一个节点应该只做一件能用一句话说清的事：检索、给文档打分、调用模型、写文件。这句话本身就是判据 —— 需要
两句话的节点就是两个节点。

大小之所以重要，是因为所有运维能力都以节点为单位附着。重试会重跑整个节点，所以既扣款又发邮件的节点在重试时
会把邮件发两遍。缓存条目覆盖整个节点，所以把确定性计算和时间戳日志混在一起的节点无法被缓存。超时会取消整个
节点，所以不能被打断一半的节点需要自己的边界。

**经验法则：** 如果重试这个节点会重复一次副作用，那个副作用就应该待在另一个节点里。

## 3. 边是静态的，路由是动态的

边是关于流程的事实，路由器是运行时做出的判断。下一步不依赖状态时用边，依赖状态时用路由器。用 `Command`
应该是个有意的选择：当"写状态"和"跳转"是同一个决定（"这份文档不相关，回到打分"）时它是对的，当两者可以
分开时它就是错的。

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

有两条性质值得坚持。路由器保持纯粹：读状态、返回目的地，什么都不写。循环的退出条件总是可以从状态达到，
递归上限只是兜底，而不是方案本身。

**经验法则：** 如果一个路由器只能返回同一个节点，那说明循环条件缺失了。

## 4. 持久化按图决定

编译时配置 checkpointer，运行就变得可恢复、可查询、可中断；不配置，图就是一个纯函数。这个决定属于图，不
属于节点：以后再加 saver 时，节点一行都不用改，因为状态本身没有变，只是被写了下来。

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

持久化唯一改变的是调用处的约定：配了 saver 的图在运行时要求 `thread_id`，缺少它时直接报错，而不是猜一个
线程。

**经验法则：** 只要运行需要可恢复、可查询或可中断，saver 从第一天就在，而不是第一次事故之后才补。

## 5. 子图是组合的边界

子图是当作节点使用的编译图。当子流程需要自己的状态 schema、自己的检查点，或被第二个父图复用时，它就是正确
答案。把这样的子流程摊平进父图的通道，正是图变得无法阅读的原因：父图长出一堆自己从不读取的通道，子流程的
不变量也失去了表达位置。

边界同样有代价。子图会带一个命名空间，所以状态查询必须点名它，子图内部的暂停也必须经由它恢复。只有当一段
逻辑可复用或可独立测试时，这个代价才值得付；两个刚好共享前缀的节点不值得。

**经验法则：** 会被复用的、或者自带 schema 的，做成子图；其余留在父图里。

## 清单

- [ ] 通道列出来了，每个都有归属或 reducer。
- [ ] 每个节点都有一句话的职责，且重试时不会重复副作用。
- [ ] 每个分支要么是边（静态）、要么是路由器（动态），并且每个循环都能结束。
- [ ] 任务数量在运行时才确定时，扇出用 `Send`。
- [ ] checkpointer 的决定只做一次，在 `compile()` 那里。
- [ ] 任何被复用的东西都是子图，而不是拷贝。

## 反过来读一张已有的图

同样的五个决定也能从一张成品图里读出来，这是找出"它为什么难改"的最快路径。先读 schema：写入者超过两个的
通道，就是一个缺失的抽象。再读节点：函数体里调了三个服务的节点，就是一个缺失的边界。再读路由器：读了五个
通道的路由器，是一个还没被命名的决定。再读 `compile()`：为某个功能加上、却被每次运行继承的 saver，是一项
没人主动选择的成本。最后读子图列表：几百行的图里列表为空，通常意味着漏掉了一个边界。

## 常见陷阱

| 陷阱 | 症状 | 处理方式 |
|---|---|---|
| 先设计节点，再想通道 | 两个节点写同一个通道，运行时抛 `InvalidUpdateError` | 给通道配 reducer，或让其中一个写入者独占 |
| 一个节点里藏着子流程 | 节点无法单独测试，重试时重复多个副作用 | 拆分它，或把子流程提升为子图 |
| 路由器里写状态 | 回放之后决定与更新互相矛盾 | 把写入移进节点，让路由器保持纯粹 |
| 循环没有状态驱动的出口 | 只有触到递归上限时运行才结束 | 把退出条件放进状态 |
| 很晚才加 saver | 此前所有测试都需要 `thread_id` | 在 `compile()` 处一次决定，不需要时传 `None` |
| 为两个节点建子图 | 只有命名空间开销，没有复用 | 留在父图，等到第二个消费者出现 |

## 下一步

- [工作流与智能体](workflows-and-agents.md) — 六种编排形状，每种都是一个完整程序
- [概览](../examples/index.md) —
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
