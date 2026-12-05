# 子图

<p class="subtitle">把编译好的图当作节点，拥有自己的命名空间。</p>

编译好的图本身就是一个节点，这就是组合机制：子图拥有自己的通道、检查点命名空间与中断，父图只看到边界允许
的部分。一张庞大的工作流因此可以拆成几张各自可测试、可版本化、可复用的小图。

组合是让图保持可读的方式。父图陈述阶段 —— 准备、研究、总结 —— 每个阶段都是一张有自己节点、测试与历史的
图。

## 把编译图当作节点

子图是一个"函数体是另一张图"的节点。它在自己的命名空间里运行，因此它的检查点与流出的数据块都能与父图区分。

<figure class="dg">
--8<-- "snippets/diagrams/subgraph-boundary.zh.svg"
<figcaption><strong>图 1。</strong>父图把子图当作一个节点调度；子图在自己的命名空间下运行自己的节点，只有它改动过的通道穿过边界。</figcaption>
</figure>

父图的 `research` 节点是一个任务，尽管子图内部跑了两步。子图的检查点挂在 `research:<task id>` 下，它流出
的数据块也带这个命名空间。两条虚线是唯一的数据通路：父图传下去的输入，以及子图发布回来的通道写入。

## 组合两张图

把编译好的图传给 `add_node` 就注册成一个节点。子图在父图之前编译，因此它可以单独调用、单独测试。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 1}
```

父图把子图当作一个 super-step。子图内部可能走三步，但从父图的角度看，这个节点被调度了一次，然后写入了它的
通道。

## 边界上的状态

父子之间共享的是通道**名字**，不是对象。父图把状态传下去，子图读取自己 schema 声明过的部分，父图合并子图
改动过的部分。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1, "y": 5})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 1} —— y 不是父图的通道
```

子图写了 `x` 和 `y`，父图只声明了 `x`，因此 `y` 不会出现在父图状态里。反过来也一样：子图没有声明的通道，
即使父图带着它，子图也看不见。

因为共享的是名字，形状不同的两张图需要一步映射。Python 侧的映射就是一层包装节点，在进入子图前后各翻译一次。
Rust 构建器提供 `add_subgraph_mapped`，接收输入闭包 `Fn(&S) -> Result<Sub>` 与输出闭包
`Fn(&Sub, &S) -> Result<NodeOutput>`，用同样的翻译替代包装图。

## 命名空间

子图运行拥有自己的检查点命名空间，由父命名空间、节点名与任务 id 推导而来。每个子图检查点都存放在该命名空间
下，因此两个兄弟子图的历史从不混淆。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
app.invoke({"x": 0}, {"configurable": {"thread_id": "ns"}})
print([name for name, _ in app.get_subgraphs()])     # ['sub']
```

`get_subgraphs()` 为直接子图产出 `(命名空间, 图)` 对；`recurse=True` 会继续向下遍历。读取子图状态时在
config 里写它的命名空间，子图也可以在不触碰兄弟子图的情况下被恢复。

## 跨边界的中断

子图里的 `interrupt()` 会让**父图**暂停：父图的 `next` 指向子图节点，父图上的 `Command(resume=…)` 流入
子图。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)              # 暂停；next 是 ("sub",)
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

checkpointer 必须由父图持有。子图在编译时继承父图的 saver，因此它自己不需要配；如果用自带 saver 的图作为
子图，那个 saver 会被保留。

## 跨边界的流式输出

`subgraphs=True` 时子图的数据块带子图命名空间，父图的数据块带空命名空间。不加这个开关时子图的块会被丢弃，
父图只报告子图节点自己的写入。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

for namespace, payload in outer.compile().stream(
    {"x": 0}, stream_mode="updates", subgraphs=True
):
    print(namespace, payload)
# ('sub:…',) {'i': {'x': 1}}
# ()          {'sub': {'x': 1}}
```

Rust 侧的开关是 `RunConfig::with_stream_subgraphs(true)`，数据块以
`StreamChunk::Subgraph { namespace, chunk }` 的形式包裹子图自己的变体。

## 回到父图

子图里的节点可以把控制权交回父图：Python 里用 `Command(graph=PARENT, goto=…)`，Rust 里用
`NodeOutput::goto_parent(node)`。这次写入落在父图状态里，被指名的父节点被调度。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})

def jump(state):
    return lg.Command(graph=lg.Command.PARENT, goto="after")

inner.add_node("j", jump)
inner.add_edge(lg.START, "j")
inner.add_edge("j", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_node("after", lambda state: {"x": 99})
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 99}
```

跳转会跳过子图剩余部分，让父图从 `after` 继续。`goto` 指向父图不存在的节点时是路由错误，而不是静默的空操作。

## Rust 侧

`add_subgraph` 接收 `Arc<CompiledGraph<S>>` 作为子图；子图先构建并编译，父图随后按名字调度它。

```rust
// 摘自 examples/subgraph/native_demo.rs
.add_subgraph("scaled", child())
.set_entry_point("dispatch")
.add_edge("worker", "reduce")
.add_edge("reduce", "scaled")
.set_finish_point("scaled")
```

`add_subgraph_mapped` 是形状不同的版本：输入闭包从父状态构造子状态，输出闭包把子状态转回父图的写入。
`CompiledGraph::subgraphs()` 返回直接子图，`subgraph_states(thread)` 返回每个子命名空间的最新状态，
`subgraph_namespace(parent, name, task_id)` 在需要直接寻址子图时拼出命名空间字符串。

!!! warning "一条过时的文档注释"
    `add_subgraph` 自己的文档注释说嵌套中断会表现为节点失败。共享的 `run_subgraph` 路径实现了子图暂停与
    恢复，测试套件也覆盖了映射形式，因此那句话应当视为过时说明，而不是能力限制。

## 选择组合方式

| 需求 | 形状 | 什么时候选 |
|---|---|---|
| 在多张父图里复用一张图 | `add_node(name, compiled)` | 同一个阶段出现在不止一条工作流里 |
| 让某个阶段有自己的历史与测试 | 子图 | 该阶段复杂到值得单独一个文件 |
| 父子状态形状不同 | `add_subgraph_mapped`，或包装节点 | 两张图不共享通道名 |
| 在阶段内暂停、由父层回答 | 子图 + 父图 checkpointer | 暂停属于该阶段，但调用方在上一层 |
| 一张扁平的图 | 直接用节点 | 工作流少于十个节点左右 |

子图的代价是一条边界：状态映射、一个命名空间，以及多一份要同步的 schema。扁平图的代价是更长的文件。在一个
可以独立测试的阶段处拆分通常值回这条边界；把每个辅助函数都拆开则不划算。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 父图状态里缺少子图的值 | 父图没有声明该通道 | 加上通道，或在包装节点里映射 |
| `get_state` 只看到父图 | 子图有自己的命名空间 | 用子图的 `checkpoint_ns` 读取 |
| 子图的中断没有让父图暂停 | 父图编译时没有 checkpointer | 给父图配 saver |
| 子图的数据块缺失 | `subgraphs` 默认为假 | 在运行配置里打开 |
| 子图忽略父图的 saver | 自带 saver 的子图会保留它 | 子图不配 saver，以继承父图的 |
| `Command(graph=PARENT)` 抛路由错误 | `goto` 指向父图不存在的节点 | 使用父图声明过的节点 |
| 改了子图但父图接线没变 | `compile()` 已用旧的子图冻结父图 | 子图改动后重新构建父图 |

## 下一步

- [并行](parallelism.md) — superstep、扇出、汇合与 `Send`
- [容错](fault-tolerance.md) — 节点失败时的重试、超时与错误处理
- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
