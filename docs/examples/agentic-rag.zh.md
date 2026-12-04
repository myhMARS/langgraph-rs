# 构建检索 agent

<p class="subtitle">由模型决定是否检索的 agent 循环。</p>

检索 agent 让**模型**决定要不要检索，而不是每一轮都先检索。图就是[工作流与智能体](../guides/workflows-and-agents.md)
里的 agent 循环，只是工具换成了检索器。

下面的检索器是一个作用于小语料的普通函数，所以整个程序不需要模型或向量库就能跑。把 `search` 换成真实检索器
只改一个函数，图不变。

## 图

```mermaid
flowchart LR
    start(["START"]) --> model["model"]
    model --> need{"要求检索吗"}
    need -- 是 --> search["search<br/>检索工具"]
    search --> model
    need -- 否 --> finish(["END"])
```

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

CORPUS = {
    "superstep": "一个 super-step 会执行所有被调度的节点、合并写入，然后计算边。",
    "checkpoint": "检查点保存通道值、待执行任务与元数据。",
}


def model(state):
    """对话模型的替身：先检索一次，再根据工具结果作答。"""
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[{
            "name": "search", "args": {"query": "superstep"}, "id": "c1",
        }])]}
    documents = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"依据 1 份文档：{documents[0]}")]}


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
print([message.type for message in out["messages"]])       # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)
# 依据 1 份文档：一个 super-step 会执行所有被调度的节点、合并写入，然后计算边。
```

## 为什么是这个形状

- **由模型决定。** `model` 之后的条件边让检索成为可选；固定成 `model → search → model` 的链会对每个问题都检索。
- **工具结果是消息。** `ToolNode` 追加一条 `ToolMessage`，下一次模型调用就像读普通消息那样读到检索到的文本。
- **只有一个循环头。** 所有路径都回到 `model`，这才让递归上限成为真正的兜底。

## 换成真实检索器

只有 `search` 知道语料。向量库版本保持签名（`query: str -> str`），图完全不变：

```python
def search(query: str) -> str:
    hits = index.search(query, k=3)          # 你的检索器
    return "\n\n".join(hit.page_content for hit in hits)
```

如果检索器会瞬时失败，给节点配重试策略（见[容错](../guides/fault-tolerance.md)）。

## 给答案加上引用

把检索到的文档同时写进状态，作答节点就能把它们带上：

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
# why -> 2 docs
```

## 下一步

- [构建查询 agent](sql-agent.md) — 由模型编写查询、而不是检索文本的 agent 循环
- [案例](../case-studies.md) — 六个可运行程序，以及各自背后的指南
- [与 LangGraph 对照](../comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
