# 示例

<p class="subtitle">十二个可直接运行的示例，覆盖文档所述的功能面。</p>

每个示例都是完整程序：复制成文件就能跑，每个 `print` 后面的注释就是真实输出。它们都在 release 构建上
执行过，同样的程序在 `docs/comparison/` 里还有 Python LangGraph 版本。

<div class="grid cards" markdown>

-   __1. 最小状态图__

    ---

    一个节点、一条边、一个有类型的通道。

    [:octicons-arrow-right-24: 打开](minimal-state-graph.md)

-   __2. 通道与 reducer__

    ---

    `last_value`、自定义 reducer，以及未写入通道的默认值。

    [:octicons-arrow-right-24: 打开](channels-and-reducers.md)

-   __3. 条件路由__

    ---

    路由到条件满足为止的循环。

    [:octicons-arrow-right-24: 打开](conditional-routing.md)

-   __4. 暂停等待人工输入__

    ---

    在节点内暂停、查看状态、带着答案继续。

    [:octicons-arrow-right-24: 打开](interrupts.md)

-   __5. 流式观察一次运行__

    ---

    一次运行里的 `values`、`updates` 与 `custom` 数据块。

    [:octicons-arrow-right-24: 打开](streaming.md)

-   __6. 检查点与时间旅行__

    ---

    重放一个线程，并从更早的步骤分叉。

    [:octicons-arrow-right-24: 打开](checkpoints-and-time-travel.md)

-   __7. 并行与 `Send`__

    ---

    同一 super-step 里的两个节点，然后按元素扇出。

    [:octicons-arrow-right-24: 打开](parallelism-and-send.md)

-   __8. 记忆与 store__

    ---

    把跨线程的事实放进 store。

    [:octicons-arrow-right-24: 打开](memory-store.md)

-   __9. 异步节点__

    ---

    await 节点，并并发执行 super-step。

    [:octicons-arrow-right-24: 打开](async-nodes.md)

-   __10. 提前停止运行__

    ---

    在 super-step 边界停下，保留已完成的工作。

    [:octicons-arrow-right-24: 打开](cooperative-stop.md)

-   __11. 构建检索 agent__

    ---

    由模型决定是否检索的 agent 循环。

    [:octicons-arrow-right-24: 打开](agentic-rag.md)

-   __12. 构建查询 agent__

    ---

    同样的循环，换成查询工具。

    [:octicons-arrow-right-24: 打开](sql-agent.md)

</div>

## 每个示例练习什么

十二个示例覆盖 API 的不同部分，因此可以任意顺序阅读。

```mermaid
flowchart LR
    examples["十二个示例"] --> basics["基础<br/>最小图、通道"]
    examples --> control["控制流<br/>路由、Send、提前停手"]
    examples --> state["状态与记忆<br/>时间旅行、store"]
    examples --> async["并发<br/>异步节点、流式输出"]
    examples --> agents["智能体<br/>RAG、查询、中断"]
```

## 更完整的形式

仓库的 [`examples/`](https://github.com/myhMARS/langgraph-rs/tree/master/examples) 目录为每个特性
准备了三份实现 —— **LangGraph 参考实现**、**Python 绑定实现**、**原生 Rust 实现**，外加一个断言三者
一致的对照脚本。

## 下一步

- [最小状态图](minimal-state-graph.md) — 最小的完整图：START、一个节点、END
- [通道与 reducer](channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
