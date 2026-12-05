# 构建查询 agent

<p class="subtitle">由模型编写查询、而不是检索文本的 agent 循环。</p>

查询 agent 通过针对结构化数据编写查询来回答问题，而不是检索文本。图与检索那一页的 agent 循环相同，
只有工具不同。模型在「调用查询工具」与「直接作答」之间选择，作答时循环结束。

## 问题

从一张进程内的表里回答「哪些用户是 pro 套餐」。执行器接收表名与过滤条件，应用它们，返回模型可以转述的
一句话。换成真实数据库时只替换一个函数体，图不动。

<figure class="dg">
--8<-- "snippets/diagrams/ex-sql-agent-loop.zh.svg"
<figcaption><strong>图 1。</strong>模型写出工具调用，<code>run_query</code> 读取进程内的表，工具消息
回到模型，当模型不再调用工具时运行结束。</figcaption>
</figure>

工具独占后端。这就是本页的核心设计决定：表名、过滤条件与错误处理都住在 `run_query` 里，所以当字典变成
驱动时，图、路由器与提示词都不需要改。

## 程序

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

TABLES = {
    "users": [
        {"id": 1, "name": "Ada", "plan": "pro"},
        {"id": 2, "name": "Grace", "plan": "free"},
    ]
}


def model(state):
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "run_query", "args": {"table": "users", "where": "plan=pro"}, "id": "c1"},
        ])]}
    rows = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=rows[0])]}


def run_query(table: str, where: str = "") -> str:
    """在内存表上执行一次查询。"""
    rows = TABLES.get(table, [])
    if not rows:
        raise ValueError(f"unknown table {table}")
    if where:
        key, _, value = where.partition("=")
        rows = [row for row in rows if str(row.get(key)) == value]
    return f"{len(rows)} row(s): " + ", ".join(row["name"] for row in rows)


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("run_query", lg.prebuilt.ToolNode([run_query]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "run_query" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("run_query", "model")

out = graph.compile().invoke({"messages": [("user", "哪些用户是 pro 套餐？")]})
print([message.type for message in out["messages"]])
print(out["messages"][-1].content)
```

```text
['human', 'ai', 'tool', 'ai']
1 row(s): Ada
```

模型那一轮带着 `tool_calls`，参数是普通 JSON 对象，`ToolNode` 把它拆成 `run_query` 的关键字参数。工具
返回字符串，工具消息携带它，第二次模型调用把它转述成答案。

## 循环逐步展开

| super-step | 节点 | 决定 | 写入 |
|---|---|---|---|
| 1 | `model` | 这个问题需要查询 | 带一个 `tool_call` 的 `AIMessage` |
| 1 | `model` 上的路由器 | 消息带工具调用 | 路由到 `run_query` |
| 2 | `run_query` | 过滤条件选中一行 | `ToolMessage`，内容为 `1 row(s): Ada` |
| 3 | `model` | 工具已作答，可以回复 | 带句子的 `AIMessage` |
| 3 | `model` 上的路由器 | 没有工具调用 | `END` |

这里存在两个停止条件，而且它们不是一回事。路由器在模型不再请求工具时结束循环；递归上限结束的是一个
永不停止请求的模型。前者是设计，后者是护栏。

## 查询失败时

默认情况下，抛错的工具不会优雅降级：异常会一路抛到 `invoke` 的调用方。用 `handle_tool_errors=True`
构建节点，失败就变成一条工具消息，模型可以在下一轮读到它。

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages


def run_query(table: str) -> str:
    """在内存表上执行一次查询。"""
    raise ValueError(f"unknown table {table}")


def model(state):
    return {"messages": [AIMessage(content="", tool_calls=[
        {"name": "run_query", "args": {"table": "orders"}, "id": "c1"},
    ])]}


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("run_query", lg.prebuilt.ToolNode([run_query], handle_tool_errors=True))
graph.add_edge(lg.START, "model")
graph.add_edge("model", "run_query")
graph.add_edge("run_query", lg.END)

out = graph.compile().invoke({"messages": [("user", "list orders")]})
failed = out["messages"][-1]
print(failed.type, failed.status)
print(failed.content)
```

```text
tool error
Error: ValueError('unknown table orders')
 Please fix your mistakes.
```

节点仍然写出一条 `tool` 消息，所以「工具节点之后回到模型」的循环给了模型改对表名的机会。被拒绝的查询
因此成为对话中的一轮，而不是一次死掉的运行。

## 同一张图的 Rust 写法

原生工具把调用参数作为一个 `Value` 接收，并返回 `Value`，所以查表逻辑是同样的代码，只是解析更显式。

```rust
// examples/tools/native_demo.rs —— 循环中工具一侧在原生 API 上的写法。
use langgraph_rs::prebuilt::{ToolDefinition, ToolNode};
use langgraph_rs::{JsonState, RunConfig, START, StateGraph, StateSchema, reducers};

fn schema() -> StateSchema {
    StateSchema::dynamic()
        .with_reducer("messages", reducers::messages())
        .last_value("user")
}

fn build() -> langgraph_rs::CompiledGraph<JsonState> {
    let tools = ToolNode::new([ToolDefinition::new("add", |args: Value| {
        let a = args.get("a").and_then(Value::as_i64).unwrap_or_default();
        let b = args.get("b").and_then(Value::as_i64).unwrap_or_default();
        Ok(json!((a + b).to_string()))
    })]);
    StateGraph::<JsonState>::with_schema(schema())
        .add_node("tools", move |state: &JsonState| tools.execute(state))
        .add_edge(START, "tools")
        .set_finish_point("tools")
        .compile()
        .expect("graph compiles")
}
```

示例里的工具是 `add` 而不是 `run_query`，可以迁移过来的是形状。`reducers::messages()` 就是原生的
`add_messages`，而 `ToolNode::execute` 把工具消息追加到那个通道。

## 为什么是这个形状

- **工具独占后端。** 只有 `run_query` 知道表结构，所以把字典换成驱动不需要动程序里的其他部分。
- **错误也是一轮。** 用 `handle_tool_errors=True` 时，被拒绝的查询变成工具消息，模型可以再试一次；
  不用它，运行就直接结束。
- **循环有边界。** 每条路径都回到 `model`，递归上限拦住一个始终不接受答案的重试循环。

一旦工具背后是真实数据库，有两条规则：用参数绑定而不是把值拼进语句；在工具内部打开连接，这样重试不会
复用已经坏掉的句柄。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 工具抛错且没有错误策略 | 异常抛到 `invoke` 的调用方 | 用 `handle_tool_errors=True` 构建节点，或在工具内捕获 |
| 把值拼进语句 | 查询既容易注入，也容易出引号问题 | 用参数绑定 |
| 在 import 时打开连接 | 重试会复用坏掉的句柄 | 在工具内部打开 |
| 替身模型总是调用工具 | 循环跑到递归上限 | 一旦有工具消息就作答 |
| 把表名混进过滤字符串 | 工具无法校验表名 | 表名与过滤条件作为两个参数传入 |
| 直接返回行对象 | 消息内容是它们的字符串形式 | 在工具内把答案渲染成文本 |

## 下一步

- [案例](../case-studies.md) — 六个可运行程序，以及各自背后的指南
- [与 LangGraph 对照](../comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
- [兼容性](../compatibility.md) — 迁移路径与仍然存在的行为差异
