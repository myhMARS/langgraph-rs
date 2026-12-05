# 可视化你的图

<p class="subtitle">把图渲染成 Mermaid、PNG 或 DOT。</p>

编译后的图知道自己的节点、静态边与路由声明，因此它不运行任何东西就能描述自己。绘制辅助方法把这份描述变成
Mermaid 文本、Graphviz DOT 文档或 PNG 图片，让结构可以在合并请求、笔记本或设计文档里被审阅。

## 从编译后的图到一张图

渲染是只读步骤：编译后的图产出结构描述，各个渲染器再把这份描述变成一种产物。

<figure class="dg">
--8<-- "snippets/diagrams/viz-render-pipeline.zh.svg"
<figcaption><strong>图 1。</strong>编译后的图被读取一次成为结构描述，三个渲染器把它变成 Mermaid 文本、DOT 文档或 PNG 字节。</figcaption>
</figure>

整条流水线里没有一步会执行节点或触碰检查点。结构描述按声明顺序列出节点、静态边、带声明目标的
条件边、重试与暂停标注，以及子图。Mermaid 渲染器把这份形状保留为文本，DOT 渲染器保留为 Graphviz 能读的
图描述，PNG 路径则是把 DOT 文档喂给 `dot`。

这个顺序解释了失败模式：没编译过的图没有结构可渲染；Mermaid 文档的完整程度取决于路由声明；PNG 一步在
Graphviz 未安装时失败。文本与 DOT 渲染从不需要外部程序。

## 图背后的结构

`get_graph()` 返回渲染器所消费的结构描述，它是一个 langchain-core 图对象，带 `nodes`、`edges` 与
`to_json()`。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_node("double", lambda state: {"n": state["n"] * 2})
graph.add_edge(lg.START, "bump")
graph.add_conditional_edges("bump", lambda state: "double" if state["n"] < 3 else lg.END)
graph.add_edge("double", lg.END)

app = graph.compile()
structure = app.get_graph()
print(sorted(structure.nodes))
print(structure.to_json()["edges"])
```

节点列表包含合成的 `__start__` 与 `__end__` 标记，因为边已经引用了它们。`to_json()` 是同一份信息的
纯数据形式，适合在测试里 diff，或发给自行绘图的服务。

## Mermaid 文本

`to_mermaid()` 把图渲染成 Mermaid 的 `graph TD` 文档。输出刻意保持机械：一行一个节点，`START` 与
`END` 画成药丸形，静态边是实线箭头，每条条件边都有一个路由节点。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("check", lambda state: {"n": 1})
graph.add_node("publish", lambda state: {"n": 2})
graph.add_node("fix", lambda state: {"n": 3})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges(
    "check",
    lambda state: "ok" if state["n"] < 2 else "bad",
    {"ok": "publish", "bad": "fix"},
)
graph.add_edge("publish", lg.END)
graph.add_edge("fix", lg.END)

mermaid = graph.compile().to_mermaid()
print(mermaid)
```

这段输出里有四样东西是普通示意图会丢失的：

| 输出片段 | 含义 |
|---|---|
| `%% langgraph-rs graph` | 第一行标明渲染器 |
| `n_check_router_0{"router"}` | 路由器被画成独立节点，因此条件边可见 |
| 带键名的虚线箭头 | 声明的 `path_map` 键成为边标签 |
| `retry x3` / `pause before` | 节点标签携带重试预算与中断钩子 |

**没有** `path_map` 的条件边会被画成一个没有出边的路由节点，并附一条注释列出可能的目标，因为渲染器
无法知道依赖状态的路由器会返回什么。声明映射因此既改善图片，也改善错误信息。

`get_graph().draw_mermaid()` 是语法不同的第二个渲染器：它输出 Mermaid 配置使用的 `---` 前言块，保留
合成的起止节点，并为每个声明的分支目标画一条虚线，而不是画路由节点。它适合粘进期望 LangGraph 风格图
的工具；`to_mermaid()` 则映照本库自己的路由模型。

## DOT 与 PNG

`draw_dot()` 返回 Graphviz DOT 文档，`draw_png()` 把同一份文档喂给 `dot`。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

dot = app.draw_dot()
print(dot.splitlines()[0])                 # digraph langgraph_rs {
print('"bump"' in dot)                     # True

try:
    png = app.draw_png()
except RuntimeError as error:
    print("no graphviz:", error)           # draw_png requires Graphviz `dot` on PATH: …
else:
    print("png bytes:", len(png), png[:4])  # b'\x89PNG'
```

DOT 是交换格式：任何 Graphviz 查看器都能渲染，复制进文档也不会失真，而且生成它不需要额外 Python 包。
PNG 路径是给需要图片的工具准备的便利封装，也是唯一带外部依赖的一步——`PATH` 上必须有 `dot`，缺失时
错误信息会点名这个程序。

DOT 文档保留与 Mermaid 文本相同的标注：节点标签里的 `retry x3`、`pause before`，以及用
`path_map` 键标注的虚线边。错误边则是标注为 `on error` 的点线。

## 一个完整示例

这个例子把各部分合在一起：重试策略、带映射的分支、错误边与暂停钩子，渲染成 Mermaid 文本。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node(
    "check",
    lambda state: {"n": state["n"] + 1},
    retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)),
)
graph.add_node("publish", lambda state: {"n": state["n"]})
graph.add_node("fix", lambda state: {"n": 0})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges(
    "check",
    lambda state: "ok" if state["n"] > 0 else "bad",
    {"ok": "publish", "bad": "fix"},
)
graph.add_edge("publish", lg.END)
graph.add_edge("fix", lg.END)

app = graph.compile(interrupt_before=["publish"])
mermaid = app.to_mermaid()

print("retry x3" in mermaid)          # True —— 重试策略写在节点标签上
print("pause before" in mermaid)      # True —— 中断钩子写在节点标签上
print('|"ok"|' in mermaid)            # True —— path_map 的键成为边标签
print('"fix"' in mermaid)             # True —— 映射目标是真实节点
```

把结果当作审阅材料来读。`check` 声明失败会重试三次，`publish` 声明图会在它之前停下，路由器把两个已声明
的结果连同键名都画了出来。审阅者不必打开代码就能核对图的形状，这正是把渲染放进测试里的理由。

同一张图改用 DOT 渲染并尝试生成 PNG：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("check", lambda state: {"n": state["n"] + 1})
graph.add_node("publish", lambda state: {"n": state["n"]})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges("check", lambda state: "publish", {"publish": "publish"})
graph.add_edge("publish", lg.END)

app = graph.compile()
print('label="publish"' in app.draw_dot())     # True
try:
    app.draw_png()
except RuntimeError as error:
    print("skip the image:", error)
```

## 子图与 xray

子图在父图里就是一个节点，因此父图的渲染只画到节点名为止。`get_graph(xray=True)` 会展开一层，
`get_subgraphs()` 则直接返回编译后的子图对象。

```python
import langgraph_rs as lg

child = lg.StateGraph({"v": "last_value"})
child.add_node("inner", lambda state: {"v": state["v"] + 1})
child.set_entry_point("inner")
child.set_finish_point("inner")

parent = lg.StateGraph({"v": "last_value"})
parent.add_subgraph("sub", child.compile())
parent.add_edge(lg.START, "sub")
parent.add_edge("sub", lg.END)
app = parent.compile()

print([name for name, _ in app.get_subgraphs()])     # ['sub']
print("subgraph" in app.get_graph(xray=True).draw_mermaid())   # True
```

xray 渲染把子图的节点保留在 Mermaid 的 `subgraph` 块内，并给它们的 id 加上命名空间前缀，因此 `sub`
里名为 `inner` 的节点显示为 `sub\3ainner`。这个前缀与检查点使用的命名空间相同，于是这张图既能当设计
文档，也能作为排查嵌套暂停运行的辅助。

## 哪种输出用于哪种场景

| 输出 | 方法 | 用途 | 依赖 |
|---|---|---|---|
| Mermaid 文本 | `to_mermaid()` | 在合并请求或 Markdown 页面里审阅路由 | 无 |
| LangGraph 风格 Mermaid | `get_graph().draw_mermaid()` | 粘进期望 LangGraph 语法的工具 | langchain-core |
| DOT | `draw_dot()` | 在任何能运行 Graphviz 的地方渲染、diff 结构 | 无 |
| PNG | `draw_png()` | 文档或聊天里的图片 | `PATH` 上的 Graphviz `dot` |
| JSON | `get_graph().to_json()` | 在测试里断言结构 | langchain-core |
| 子图列表 | `get_subgraphs()` | 递归遍历组合图 | 无 |

## 同样的调用在 Rust 里

Rust 把渲染器暴露为 `CompiledGraph` 上的方法，编译这一步不变：图是被读取的，而不是被运行的。

| 调用 | 返回 | 说明 |
|---|---|---|
| `to_mermaid()` | `String` | 带路由节点与标注的 `graph TD` 文档 |
| `to_dot()` | `String` | `digraph langgraph_rs` 文档 |
| `to_ascii()` | `String` | 面向终端的紧凑映射 |
| `draw_png()` | `Result<Vec<u8>>` | 调用 `dot`；失败时的信息会点名 Graphviz |
| `graph_spec()` | `Value` | 节点与边的 JSON 描述 |
| `node_names()` | `impl Iterator<Item = &str>` | 声明顺序 |
| `subgraphs()` | `&IndexMap<String, Arc<CompiledGraph<S>>>` | 仅直接子图 |

移植脚本时有两处差异需要注意。`to_ascii()` 在 Python 里没有对应物，它是唯一面向终端而不是文档的渲染器。
`graph_spec()` 是 JSON 描述，Python 的对应物是 `get_graph().to_json()`，两者并不共享同一套 schema，因此
针对其中一个写的断言无法直接移植到另一个。

可编译示例集不包含可视化示例，所以这里不给出 Rust 片段：上面的方法就是全部接口，而且它们不接受参数。

## 常见陷阱

| 陷阱 | 后果 | 处理 |
|---|---|---|
| 渲染一个从未编译的图 | 没有结构可读 | 渲染 `compile()` 的结果而不是构建器 |
| Mermaid 图里缺少某条条件边 | 路由器没有 `path_map`，目标未知 | 声明映射，或读路由器旁的注释 |
| CI 机器上 `draw_png` 失败 | 没有安装 Graphviz `dot` | 渲染 DOT 再另起一步转换，或安装 Graphviz |
| 在测试里比较两段 Mermaid 文本 | 节点 id 与顺序稳定，空白不易逐字匹配 | 断言子串，或比较 `to_json()` |
| 期望子图被展开 | 子图在父图里只是一个节点 | 用 `get_graph(xray=True)` 或 `get_subgraphs()` |
| 把渲染当成校验图的手段 | 渲染只读取图，不检查接线 | 编译图；校验发生在那里 |
| 把图片当成运行状态 | 渲染从不执行节点 | 读检查点获取某次运行的状态 |

## 下一步

- [概览](../persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](../persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](../persistence/stores.md) — 带命名空间与搜索的跨线程键值记忆
