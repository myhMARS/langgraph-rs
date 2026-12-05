# 应用结构

<p class="subtitle">承载一张图的项目该如何组织。</p>

图是一个值，而不是框架：一个函数构建它，`compile()` 冻结它，程序其余部分调用这个结果。下面的布局让这个
值同时对进程入口、测试和任何 HTTP 层可达，而不重复接线。它是约定，不是要求。

## 应用的整体形状

四件东西承担主要重量：状态声明、节点函数、接线，以及一个返回编译后图的构建入口。

<figure class="dg">
--8<-- "snippets/diagrams/app-module-map.zh.svg"
<figcaption><strong>图 1。</strong>调用方 —— 进程、测试套件、HTTP 处理函数 —— 都到达同一个 <code>build_graph()</code>，它把状态模块、节点模块与工具模块组装成编译后的图。</figcaption>
</figure>

从左往右读这张图：调用方看不到 `add_node` 与 `add_edge`，只看到做这件事的那个函数。状态模块由节点、检查点
与调用方共用，因此单独存在。节点模块按步骤各放一个函数，并且不导入接线，于是一个节点测试不需要图。编译后的
值位于箭头链的末端：构建一次、保留下来、交给需要它的人。

## 状态、节点与接线

状态是一份声明，节点是该状态的函数，接线是唯一知道顺序的地方。Python 里可以把三者放在不同文件，读起来仍是
一个程序。

```python
from typing import TypedDict

import langgraph_rs as lg


class AppState(TypedDict, total=False):
    question: str
    answer: str


def answer(state):
    return {"answer": state["question"] + "!"}


def build_graph(checkpointer=None):
    graph = lg.StateGraph(AppState)
    graph.add_node("answer", answer)
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)


print(build_graph().invoke({"question": "why"}))                       # {'answer': 'why!', ...}
print(
    build_graph(lg.InMemorySaver()).invoke(
        {"question": "why"}, config={"configurable": {"thread_id": "demo"}}
    )
)                                                                      # 同样的结果，这次带检查点
```

这种形状带来三个性质。`build_graph` 把协作者作为参数，因此测试传 `InMemorySaver()`，生产传可持久化的
saver。节点函数可以单独导入，用一个字典调用并断言，不需要图。状态声明是通道命名的唯一位置：给 `AppState`
增加一个通道是一处修改，而不是每个调用方一处。

## 构建入口

`build_graph` 是接线与其余一切之间的接缝。两条规则让它保持有用。

1. **返回编译后的图，而不是 builder。** 收到 `StateGraph` 的调用方还能往里加节点；收到 `CompiledGraph`
   的调用方只能运行它。
2. **把协作者作为参数。** checkpointer、store 与 cache 都是参数，函数没有隐藏的全局状态，测试可以替换其中
   任何一个。

编译会校验接线 —— 入口存在、每条边的目标都是已知节点 —— 因此这份工作值得只做一次。在启动或 import 时构建
图，保留编译后的值，并把它交给请求处理函数。每个请求重建一次图会重复这份校验，并把结果丢掉。

## 启动与配置

构建入口也是部署选择进入程序的位置。配置读一次、选好协作者、传进去；`build_graph` 以下的部分不读环境变量。

```python
import os

import langgraph_rs as lg


def build_graph(checkpointer=None):
    graph = lg.StateGraph({"question": "last_value", "answer": "last_value"})
    graph.add_node("answer", lambda state: {"answer": state["question"] + "!"})
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)


def checkpointer_from_env():
    path = os.environ.get("GRAPH_DB")
    return lg.SqliteSaver(path) if path else lg.InMemorySaver()


app = build_graph(checkpointer_from_env())
print(app.has_checkpointer())                                      # True

config = {"configurable": {"thread_id": "startup"}}
print(app.invoke({"question": "why", "answer": ""}, config)["answer"])     # why!
```

两个后果值得点明。调用 `build_graph(lg.InMemorySaver())` 的测试完全不碰环境变量，因此不会意外连上生产数据库。
进程整个生命周期只有一个 saver，连接池因此只打开一次，而不是每个请求一次。配了 saver 的图每次调用都需要
thread id，这正是调用方保存它的原因。

## Rust 的目录布局

crate 保持同样的分隔，只是用模块而不是文件。`main.rs` 负责进程，`graph.rs` 负责接线，`state.rs` 负责
schema，`nodes/` 每个步骤一个函数。

```
src/
  main.rs            # 启动进程，调用 build_graph，invoke
  graph.rs           # build_graph() -> Result<CompiledGraph<AppState>>
  state.rs           # 状态结构体 + StateSchema
  nodes/
    mod.rs
    answer.rs
  tools.rs           # 工具函数
```

CI 会编译的那个示例就是同一个程序写在一个文件里，用注释划出模块边界：

```rust
--8<-- "examples/app_structure/docs_snippet.rs"
```

它在 `Cargo.toml` 中注册为 `docs_app_structure`，因此 `cargo run --example docs_app_structure` 可以直接
运行；API 变化会让编译失败，而不是让页面过期。

## 每部分放在哪里

| 部分 | 位置 | 原因 |
|---|---|---|
| 状态声明 | `state.py` / `state.rs` | 节点、检查点与调用方都读它 |
| 节点函数 | `nodes/` | 每个都是状态的函数，可以单独测试 |
| 接线（`add_node`、`add_edge`） | `graph.py` / `graph.rs` | 一处就能看清控制流 |
| 工具 | `tools.py` / `tools.rs` | 注册一次，由 `ToolNode` 复用 |
| 构建入口 | `build_graph(...)` | 测试与进程调用同一个函数 |
| 进程启动 | `main.py` / `main.rs` | 读取配置、打开后端、只编译一次 |

## 图变大之后

增长有三种形状，各自在布局里有不同的归属。

| 增长 | 安排 | 保持独立的部分 |
|---|---|---|
| 一个工作流内部可复用的子流程 | 由 `build_graph` 添加的子图 | 它自己的节点；由父图的运行驱动 |
| 第二个不相关的工作流 | 第二个 `build_graph`，只编译一次 | 它自己的 thread id 与编译后的值 |
| 每个租户一张图 | 接收租户 saver 的工厂函数 | saver 与配置，而不是接线 |

第一种形状让 `build_graph` 保持可读：子图由它自己的函数编译、由父图添加，两个函数都不需要知道对方的节点。
第二种是「用状态开关在两个工作流之间切换」的答案 —— 两个入口比让每个节点都带一个分支更便宜。

## 规模规则

- 一个工作流一张图。第二个不相关的工作流是第二个 `build_graph`，而不是在状态里放一个模式开关再把节点加满。
- 可复用的子流程变成子图，而不是复制一组节点。
- 三个以上节点共用一个辅助函数，通常意味着这个辅助函数该有自己的模块。
- 需要 thread id 或 store 的节点从运行时读取，而不是从全局变量读取。

## 常见陷阱

| 陷阱 | 后果 | 处理方式 |
|---|---|---|
| 在请求处理函数里编译 | 每个请求都重新校验接线 | 在启动时编译一次 |
| 接线散落在多个函数里 | 控制流没有唯一的家 | 把 `add_node` 与 `add_edge` 都留在 `build_graph` |
| 模块级的 `StateGraph` 从不编译 | 调用方拿到半成品图 | 从入口返回编译后的值 |
| 在 import 时打开数据库 | 测试一导入就连接到生产 | 在入口里打开后端并传入 |
| 节点导入了接线模块 | 出现第二张图时立刻形成循环 | 节点只导入状态 |
| 两个工作流共用一个状态开关 | 每个节点都长出一个分支 | 写第二个 `build_graph` |

## 下一步

- [测试](testing.md) — 测试节点、整图、检查点、中断与失败
- [本地运行一个服务](local-server.md) — 在没有内置服务器的情况下用 HTTP 暴露编译后的图
- [部署](deployment.md) — 构建并分发原生扩展
