# 应用结构

<p class="subtitle">托管一张图的项目该怎么分层。</p>

图是一个值，不是框架：由一个函数构建、编译一次，然后交给调用方。下面这套结构随着图的增长仍然可读，
它是约定，不是要求。

## 各部分放在哪

```mermaid
flowchart TB
    entry["build_graph()<br/>唯一入口"] --> state["状态 schema<br/>通道与类型"]
    entry --> nodes["nodes/<br/>每步一个函数"]
    entry --> wiring["add_node / add_edge<br/>控制流"]
    nodes --> tools["tools<br/>集中注册"]
    tests["测试"] --> entry
    app["应用"] --> entry
```

测试与应用调用的是同一个 `build_graph`，所以测试不需要知道图是怎么接起来的。

## Rust

```
src/
  main.rs            # 构建图并调用 invoke
  graph.rs           # build_graph() -> Result<CompiledGraph<State>>
  state.rs           # 状态结构体 + StateSchema
  nodes/
    mod.rs
    retrieve.rs
    answer.rs
  tools.rs           # 工具函数
```

`graph.rs` 负责接线，节点各自成模块，可以单独测试。

```rust
--8<-- "examples/app_structure/docs_snippet.rs"
```

上面的代码由 CI 编译（`cargo run --example docs_app_structure`），页面直接引用它，因此不会与 API 脱节。

在启动时构建一次图并复用编译结果；每个请求重新编译会白费工作，配了 checkpointer 时还会重新打开后端。

## Python

```
app/
  __init__.py
  graph.py           # build_graph() -> CompiledStateGraph
  state.py           # 状态 schema
  nodes.py           # 节点函数
  tools.py           # 工具函数
tests/
  test_graph.py
```

```python { .docs-fragment }
# state.py
from typing import TypedDict

class AppState(TypedDict, total=False):
    question: str
    answer: str
```

```python { .docs-fragment }
# graph.py
import langgraph_rs as lg

from .nodes import answer
from .state import AppState


def build_graph(checkpointer=None):
    graph = lg.StateGraph(AppState)
    graph.add_node("answer", answer)
    graph.add_edge(lg.START, "answer")
    graph.add_edge("answer", lg.END)
    return graph.compile(checkpointer=checkpointer)
```

`build_graph` 把协作者作为参数传入（checkpointer、store、cache），而不是读全局变量：测试传
`InMemorySaver`，生产传真实后端。

## 同一套结构，可直接运行

上面两个代码块是模块清单。把它们内联起来就是可运行的程序：

```python
import langgraph_rs as lg


def answer(state):
    return {"answer": state["question"] + "!"}


graph = lg.StateGraph({"question": "last_value", "answer": "last_value"})
graph.add_node("answer", answer)
graph.add_edge(lg.START, "answer")
graph.add_edge("answer", lg.END)

app = graph.compile()
print(app.invoke({"question": "why", "answer": ""}))     # {'question': 'why', 'answer': 'why!'}
```

## 各部分放在哪

| 内容 | 位置 | 原因 |
|---|---|---|
| 状态 schema | `state.py` / `state.rs` | 节点、checkpointer 与调用方都要读 |
| 节点函数 | `nodes/` | 每个都是状态的函数，可单独测试 |
| 接线（`add_node`、`add_edge`） | `graph.py` / `graph.rs` | 一个地方就能看全控制流 |
| 工具 | `tools.py` / `tools.rs` | 集中注册，`ToolNode` 复用 |
| 构建入口 | `build_graph(...)` | 测试与应用调用同一个函数 |

## 规模上的判断

- 一个工作流一张图。不相关的工作流是第二个 `build_graph`，而不是在状态里加模式开关再加节点。
- 可复用的子流程做成子图，而不是复制一组节点。
- 三个以上节点共用同一个辅助函数，通常说明它该独立成模块。

## 下一步

- [测试](testing.md) — 测试节点、整图、检查点、中断与失败路径
- [本地运行一个服务](local-server.md) — 不自带服务端时，如何通过 HTTP 暴露一张已编译的图
- [部署](deployment.md) — 构建与分发这个原生扩展
