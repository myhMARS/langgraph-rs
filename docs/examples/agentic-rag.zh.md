# 构建检索 agent

<p class="subtitle">由模型决定是否检索的 agent 循环。</p>

检索 agent 把搜索放在工具后面，由模型决定何时调用它。图就是标准的 agent 循环 —— 模型、条件边、工具、
回到模型 —— 停止条件是最后一条消息上没有工具调用。固定的 `model → search → model` 链无法表达这个
决定，这也是那条边必须是条件边的原因。

## 问题

从一个小语料里回答问题，并且只在模型要求检索时才检索。程序用一个替身模型和一个查表函数，因此整个循环
不需要网络、向量库或 API key 就能跑；之后替换其中任何一个都不改变图。

<figure class="dg">
--8<-- "snippets/diagrams/ex-rag-loop.zh.svg"
<figcaption><strong>图 1。</strong>模型要么调用检索工具、要么直接作答；条件边读取最后一条消息，
<code>ToolNode</code> 追加一条工具消息，第二次模型调用据此作答。</figcaption>
</figure>

循环只有一个头。每条继续的路径都回到 `model`，唯一的出口是那条「没有工具调用」的分支。单头结构让递归
上限成为有意义的兜底：一个不断要求检索的模型会耗尽 super-step，而不是永远跑下去。

## 程序

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

CORPUS = {
    "superstep": "一个 super-step 会执行所有被调度的节点、合并写入，然后计算边。",
    "checkpoint": "检查点保存通道值、待执行任务与元数据。",
}


def model(state):
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "search", "args": {"query": "superstep"}, "id": "c1"},
        ])]}
    found = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"依据 1 份文档：{found[0]}")]}


def search(query: str) -> str:
    """在语料里查一个词。"""
    return CORPUS.get(query, "no match")


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("search", lg.prebuilt.ToolNode([search]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "search" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("search", "model")

out = graph.compile().invoke({"messages": [("user", "什么是 superstep？")]})
print([message.type for message in out["messages"]])
print(out["messages"][-1].content)
```

```text
['human', 'ai', 'tool', 'ai']
依据 1 份文档：一个 super-step 会执行所有被调度的节点、合并写入，然后计算边。
```

通道是 `add_messages`，所以每个节点都在追加对话记录，而不是替换它。初始的 `("user", …)` 元组可以当作
消息简写。路由器读取最后一条消息，只有它带 `tool_calls` 时才返回 `search`，否则返回 `END`。

## 循环逐步展开

| super-step | 节点 | 决定 | 写入 |
|---|---|---|---|
| 1 | `model` | 这个问题需要检索 | 一条带单个 `tool_call`、内容为空的 `AIMessage` |
| 1 | `model` 上的路由器 | 消息带工具调用 | 路由到 `search` |
| 2 | `search` | 工具返回语料条目 | 一条 `status="success"` 的 `ToolMessage` |
| 3 | `model` | 已有工具消息，可以作答 | 一条带最终文本的 `AIMessage` |
| 3 | `model` 上的路由器 | 没有工具调用 | `END` |

`ToolNode` 从最后一条消息读取 `tool_calls`，按名字用调用里的参数调用每个工具，并为每次调用追加一条
`ToolMessage`。工具内部抛错时，如果节点是用 `handle_tool_errors` 构建的，就会被报成
`status="error"` 的工具消息；否则异常会一路抛到调用方。

## 同一张图的 Rust 写法

原生 `ToolNode` 持有 `ToolDefinition`，需要读图状态的工具用 `with_state` —— 对应 Python 侧的
`InjectedState`。

```rust
// examples/tools/native_demo.rs —— ToolNode 与两个工具在原生 API 上的写法。
use langgraph_rs::prebuilt::{ToolDefinition, ToolNode};
use langgraph_rs::{JsonState, RunConfig, START, StateGraph, StateSchema, reducers};

let tools = ToolNode::new([
    ToolDefinition::new("add", |args: Value| {
        let a = args.get("a").and_then(Value::as_i64).unwrap_or_default();
        let b = args.get("b").and_then(Value::as_i64).unwrap_or_default();
        Ok(json!((a + b).to_string()))
    }),
    // State-aware tool: the native counterpart of `InjectedState`.
    ToolDefinition::with_state("lookup", |args: Value, state: &JsonState| {
        let query = args
            .get("query")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let user = state
            .get("user")
            .and_then(Value::as_str)
            .unwrap_or_default();
        Ok(json!(format!("{query}|{user}")))
    }),
]);

StateGraph::<JsonState>::with_schema(schema())
    .add_node("tools", move |state: &JsonState| tools.execute(state))
    .add_edge(START, "tools")
    .set_finish_point("tools")
    .compile()
    .expect("graph compiles")
```

Rust 示例只把 `ToolNode` 当作唯一节点运行；上面的 agent 循环补上示例省略的两部分：它前面的模型节点，
以及它后面的条件边。

## 为什么是这个形状

- **由模型决定。** `model` 之后的条件边让检索成为可选项。固定链路会对每个问题都检索，包括模型本来
  就能直接回答的那些。
- **工具结果是消息。** `ToolNode` 追加一条 `ToolMessage`，于是第二次模型调用就像读普通一轮那样从对话
  记录里读到检索文本，不需要另一个通道来合并。
- **只有一个循环头。** 每条继续的路径都回到 `model`，所以递归上限统计的是同一个循环的圈数，停止条件
  也集中为一条边的条件。

## 给答案加上引用

检索结果通常需要被引用。把检索到的文档存在对话记录旁边的通道里，就能在不动循环的前提下做到这一点。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"question": "last_value", "documents": "last_value", "answer": "last_value"})
graph.add_node("search", lambda state: {"documents": ["doc-1", "doc-2"]})
graph.add_node(
    "answer",
    lambda state: {"answer": f"{state['question']} -> {len(state['documents'])} docs"},
)
graph.add_edge(lg.START, "search")
graph.add_edge("search", "answer")
graph.add_edge("answer", lg.END)

print(graph.compile().invoke({"question": "why", "documents": [], "answer": ""})["answer"])
```

```text
why -> 2 docs
```

换成真实检索器时，`search` 节点把检索到的文档写进 `documents`，把格式化后的工具消息写进对话记录；
作答节点从 `documents` 取引用，而模型读的是对话记录。若检索器会瞬时失败，节点正是放重试策略的地方 ——
见[容错](../guides/fault-tolerance.md)。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 固定成 `model → search → model` 的链 | 每个问题都会检索，包括本来直接可答的 | 按 `tool_calls` 路由 |
| `messages` 通道没有 `add_messages` | 每个节点替换对话记录，工具结果消失 | 用 `messages` reducer 声明该通道 |
| 在模型运行前读 `state["messages"][-1]` | 路由器看到的是用户消息，它没有 `tool_calls` | 在模型节点之后路由 |
| 替身模型没有停止条件 | 循环一直跑到递归上限 | 一旦出现工具消息就作答 |
| 工具抛错且没有错误策略 | 异常抛到 `invoke` 的调用方 | 在工具内捕获，或用 `ToolNode(..., handle_tool_errors=True)` |
| 工具返回非字符串 | 消息内容就是工具的返回值，模型看到的是它的字符串形式 | 返回文本，或在工具内序列化 |

## 下一步

- [构建查询 agent](sql-agent.md) — 由模型编写查询、而不是检索文本的 agent 循环
- [案例](../case-studies.md) — 六个可运行程序，以及各自背后的指南
- [与 LangGraph 对照](../comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
