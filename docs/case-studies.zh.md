# 案例

<p class="subtitle">六个可运行程序，以及各自背后的指南。</p>

下面每个案例都是本仓库里可直接运行的程序，并配上解释其机制的指南。它们是团队最常起步的几种形状。

## 哪个案例对应哪一页

每个案例都指向一个可运行的示例，以及解释其机制的指南。

```mermaid
flowchart LR
    hub["要搭的工作流"] --> approval["副作用之前<br/>先审批"]
    hub --> retrieval["由模型决定<br/>是否检索"]
    hub --> database["用数据库<br/>回答问题"]
    hub --> pipeline["长文档<br/>流水线"]
    hub --> revision["起草、评审、<br/>重写"]
    hub --> memory["记得住的<br/>对话"]
    approval --> e1["examples/interrupts"]
    retrieval --> e2["examples/agentic-rag"]
    database --> e3["examples/sql-agent"]
    pipeline --> e4["examples/parallelism-and-send"]
    revision --> e5["guides/workflows-and-agents"]
    memory --> e6["examples/memory-store"]
```

## 1. 副作用之前先审批

客服 agent 起草回复，人工审批通过后，图才真正执行该动作。

- 图：在真正执行副作用的节点内部调用 `interrupt()`。
- 指南：[中断](guides/interrupts.md)、[暂停等待人工输入](examples/interrupts.md)。
- 为什么适用：暂停发生在节点内部，所以动作不可能在答案到达之前执行。

## 2. 由模型决定是否检索

模型自己判断问题是否需要检索，而不是每一轮都先检索。

- 图：带检索工具的 agent 循环。
- 指南：[构建检索 agent](examples/agentic-rag.md)、[工作流与智能体](guides/workflows-and-agents.md)。
- 为什么适用：模型之后的条件边让检索成为可选。

## 3. 用数据库回答

问题被翻译成查询，工具执行它，模型汇报结果。

- 图：带查询工具的 agent 循环。
- 指南：[构建查询 agent](examples/sql-agent.md)。
- 为什么适用：工具独占后端，换驱动时图不用改。

## 4. 长文档流水线

文档被切块，每块并行摘要，最后合并。

- 图：按块 `Send` 扇出，用 `append` reducer 合并摘要。
- 指南：[并行与 Send](examples/parallelism-and-send.md)、[使用 Send 与 Command](guides/graph-api/send-command.md)。
- 为什么适用：块的数量只在运行时才知道，这正是 `Send` 的用途。

## 5. 起草、评审、重写

先写草稿，再打分，直到分数过线。

- 图：带质量闸门的循环，递归上限作兜底。
- 指南：[工作流与智能体](guides/workflows-and-agents.md)（评估者-优化者）。
- 为什么适用：退出条件在路由器里，循环必然终止。

## 6. 记得住的对话

线程内保留上下文，线程之间保留事实。

- 图：`MessagesState` 加 checkpointer，跨线程事实放 store。
- 指南：[记忆](guides/memory.md)、[记忆与 store](examples/memory-store.md)。
- 为什么适用：checkpointer 按线程，store 不按线程，两者在 `compile()` 处组合。

## 这些案例的共同点

- 图只编译一次，多次调用。
- 状态是一小组通道，不靠全局变量传数据。
- 每个循环都有退出条件，每次暂停都用 `interrupt()`。
- 行为都有 CI 会执行的片段覆盖。

## 下一步

- [与 LangGraph 对照](comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
- [架构](architecture.md) — 模块地图、superstep 算法与检查点模型
- [本地运行一个服务](guides/local-server.md) — 不自带服务端时，如何通过 HTTP 暴露一张已编译的图
