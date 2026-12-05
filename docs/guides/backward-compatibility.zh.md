# 向后兼容

<p class="subtitle">部署新版本的图而不打断暂停中的线程。</p>

检查点的寿命长于写它的代码。在线程处于暂停或执行到一半时部署新版本的图是常态，因此每类改动对进行中的运行有
什么影响，值得明确写出来。整页背后的规则只有一条：**值是数据，节点名是契约**。

## 一次部署遇上一个暂停的线程

新进程加载已存的值并执行已排队的任务。当两者对新代码都仍然成立时，改动就是安全的。

<figure class="dg">
--8<-- "snippets/diagrams/compat-change-tree.zh.svg"
<figcaption><strong>图 1。</strong>一次部署遇上一个暂停的线程：检查点被加载，新 schema 决定已存的值如何读，而一个已不存在的待执行节点会让恢复失败。</figcaption>
</figure>

从左往右读这张图：值按新代码声明的通道读取，因此 schema 改动大多是可加的。待执行任务按新代码注册的节点名匹配，
因此重命名对任何暂停在该节点上的线程都是破坏性改动。暂停点之后的一切在线程继续移动之前都不会被查看。

## 检查点里有什么

检查点里带三样东西，各自对改动的容忍度不同。

| 部分 | 内容 | 随什么变化 |
|---|---|---|
| 通道值 | 该 super-step 的状态 | schema 的增删与 reducer 改动 |
| 待执行任务 | 为下一个 super-step 调度的节点 | 节点名与图的形状 |
| 元数据 | 步号、来源、父检查点 | 图声明的任何东西都不影响它 |

恢复时读取值、按名字查找待执行任务，然后继续。检查点不记录图的边，因此暂停之后接线上的改动对线程不可见。

## 每种改动会做什么

测量方式是：把线程暂停在某个节点上，替换图，然后恢复。

| 暂停期间的改动 | 结果 | 处理方式 |
|---|---|---|
| 重命名**待执行**的节点 | 恢复失败：``node `review` failed: node `review` is not registered in this graph (failed after 1 attempt(s))`` | 保持节点名稳定，或先迁移线程 |
| 重命名已经跑过的节点 | 正常恢复；旧名字只留在历史里 | 无需处理 |
| 在声明里新增通道 | 可以恢复；该通道在节点写入之前一直为空 | 无需处理 |
| 从声明里删除通道 | 可以恢复；已存的值仍留在检查点里，并仍出现在字典状态中 | 无需处理，或迁移线程 |
| 改变通道的 reducer | 可以恢复；新 reducer 以已存的值作为左值 | 让 reducer 容忍旧形状 |
| 在暂停点之后新增节点 | 可以恢复并继续进入新节点 | 无需处理 |
| 更换检查点后端 | 只有导出并导入检查点，暂停才能保住 | `export_checkpoint` 与 `import_checkpoint` |

由状态结构体编译的 Rust 图会用 `Default` 补齐缺失的通道，因为状态类型要反序列化成结构体。把状态声明为字典的
Python 图没有这种补齐：键在节点写入之前不存在。

## 迁移一个暂停的线程

`update_state` 通过与节点相同的通道写入，因此检查点在恢复之前就与新代码一致。

```python
import langgraph_rs as lg


def build_old():
    graph = lg.StateGraph({"draft": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?")})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph


def build_new():
    graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?"), "approved": True})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph


saver = lg.InMemorySaver()
config = {"configurable": {"thread_id": "migrate"}}

paused = build_old().compile(checkpointer=saver)
paused.invoke({"draft": "v1"}, config)
print(paused.get_state(config).values)                 # {'draft': 'v1'}

upgraded = build_new().compile(checkpointer=saver)
upgraded.update_state(config, {"approved": False})     # 补上新代码期望的字段
print(upgraded.get_state(config).values)               # {'draft': 'v1', 'approved': False}

print(upgraded.invoke(lg.Command(resume="yes"), config))
# {'draft': 'yes', 'approved': True}
```

`update_state` 接受配置或线程 id；给出 `as_node` 时它还会移动指针，这正是「下一个节点已不存在」的线程被重定向
的方式。

## 把线程搬到另一个 saver

更换后端是一次拷贝，而不是格式迁移。`export_checkpoint` 产出 JSON 文档，`import_checkpoint` 把它读进任何实现
了该端口的 saver；暂停、值与 `next` 都能在往返之后保住。

```python
import json

import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value"})
graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?")})
graph.add_edge(lg.START, "review")
graph.add_edge("review", lg.END)

source = lg.InMemorySaver()
app = graph.compile(checkpointer=source)
config = {"configurable": {"thread_id": "orig"}}
app.invoke({"draft": "v1"}, config)

document = app.export_checkpoint("orig")
print(len(json.dumps(document)))                 # 一份 JSON 文档，不是二进制块

target = lg.InMemorySaver()
moved = graph.compile(checkpointer=target)
moved.import_checkpoint("copy", document)

print(moved.get_state("copy").values)            # {'draft': 'v1'}
print(moved.get_state("copy").next)              # ('review',)
print(moved.invoke(lg.Command(resume="yes"), {"configurable": {"thread_id": "copy"}}))
# {'draft': 'yes'}
```

拷贝保住的是暂停而不是历史：导入的文档只有一个检查点，因此在目标线程上读历史只返回被导出的那一行。

## 升级准则

1. **把节点名当作公开接口。** 重命名对任何暂停在该节点上的线程都是破坏性改动。
2. **重命名之前先 drain。** 让暂停的线程跑完，或先迁移，再部署新名字。
3. **优先选择可加的 schema 改动。** 新增通道没有代价；删除通道会让值留在检查点里，改变 reducer 则让旧值成为
   reducer 的输入。
4. **给线程版本化，而不是给图版本化。** 无法调和的改动，用一个新 `thread_id` 干净开始。
5. **保持检查点在相同键下可达。** 换后端需要导出与导入，而新 saver 必须在切换之前就能从部署主机访问。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 部署时重命名节点 | 暂停的线程在恢复时失败 | 先 drain 或迁移 |
| 改变中断载荷的形状 | 客户端把旧答案发给期望新形状的节点 | 给载荷版本化，或同时接受两种 |
| 以为删除的通道会消失 | 值仍在检查点里 | 迁移，或忽略多余的键 |
| 线程中途把 sqlite 换成 postgres | 新后端没有该线程的任何行 | 导出并导入检查点 |
| 在 Python 字典状态上依赖 `Default` | 键根本不存在 | 写入该值，或用 `.get` 判断 |
| 把恢复失败当成检查点损坏 | 原因通常在代码而不是数据 | 读错误信息：它给出了节点名 |

## 下一步

- [前端集成](frontend.md) — 用户界面订阅的流模式
- [Studio 与 Agent Chat UI](studio.md) — 通过 HTTP 层与 Studio 及聊天界面集成
- [Functional API](functional-api.md) — 用持久化、中断与流式包装普通函数
