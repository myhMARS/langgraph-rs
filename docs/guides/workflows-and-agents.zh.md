# 工作流与智能体

<p class="subtitle">六种编排形状，每种都是一个完整程序。</p>

大多数图都是下面六种形状之一。每种都是一个完整可运行的程序 —— 选择与控制流匹配的形状，
不要重新发明。

| 形状 | 控制流 | 什么时候用 |
|---|---|---|
| 提示链 | 固定顺序 | 每一步都在精修上一步的结果 |
| 路由 | 按分类分支 | 不同输入需要不同的处理者 |
| 并行化 | 扇出后合并 | 互不依赖的子任务可以同时跑 |
| 编排者-worker | 用 `Send` 扇出，合并结果 | 子任务数量在运行时才确定 |
| 评估者-优化者 | 循环到质量达标 | 输出可以被评判并重试 |
| 智能体 | 循环到模型不再要工具 | 下一步取决于工具结果 |

## 六种形状，一套 API

下面的每种形状都由同一组原语搭成：节点、边和一个路由。

```mermaid
flowchart TB
    subgraph chain["提示链"]
        c1["起草"] --> c2["润色"] --> c3["定稿"]
    end
    subgraph route["路由"]
        r0["分类"] --> r1["答案 A"]
        r0 --> r2["答案 B"]
    end
    subgraph parallel["并行化"]
        p0["拆分"] --> p1["worker 1"]
        p0 --> p2["worker 2"]
        p1 --> p3["合并"]
        p2 --> p3
    end
    subgraph loop["评估者循环"]
        l1["起草"] --> l2["打分"]
        l2 -->|"低于阈值"| l1
    end
    subgraph agent["智能体"]
        a1["模型"] -->|"工具调用"| a2["工具"]
        a2 --> a1
    end
```

## 提示链

最简单的形状：上一个节点的输出就是下一个节点的输入。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"text": "last_value"})
graph.add_node("clean", lambda state: {"text": state["text"].strip().lower()})
graph.add_node("shout", lambda state: {"text": state["text"] + "!"})
graph.add_edge(lg.START, "clean")
graph.add_edge("clean", "shout")
graph.add_edge("shout", lg.END)

print(graph.compile().invoke({"text": "  Hello  "}))     # {'text': 'hello!'}
```

两个 super-step、两次写入。如果某一步的失败可以恢复，给它配[重试策略](fault-tolerance.md)。

## 路由

路由器读状态并给出下一个节点名；`path_map` 声明允许的去处（未声明的名字会报错，而不是悄悄变成 `END`）。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "last_value", "reply": "last_value"})
graph.add_node("billing", lambda state: {"reply": "invoice"})
graph.add_node("tech", lambda state: {"reply": "docs"})
graph.add_conditional_edges(
    lg.START,
    lambda state: state["kind"],
    {"billing": "billing", "tech": "tech"},
)
graph.add_edge("billing", lg.END)
graph.add_edge("tech", lg.END)

print(graph.compile().invoke({"kind": "tech", "reply": ""}))   # {'kind': 'tech', 'reply': 'docs'}
```

## 并行化

从 `START` 出发的两条边把两个节点排进**同一个** super-step。reducer 把它们对同一通道的写入合并起来。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"hits": lambda left, right: left + right})
graph.add_node("a", lambda state: {"hits": ["a"]})
graph.add_node("b", lambda state: {"hits": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

print(sorted(graph.compile().invoke({"hits": []})["hits"]))    # ['a', 'b']
```

如果同一 super-step 内对同一通道有两次写入而没有 reducer，会抛 `InvalidUpdateError` —— 这是防丢更新的
护栏，不是 bug。

## 编排者-worker

worker 的数量只有在运行时才知道时，让路由器返回 `Send` 对象。每个 `Send` 带自己的输入，所以worker在合并
之前不共享状态。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "last_value", "results": lambda left, right: left + right})

def dispatch(state):
    return [lg.Send("work", {"item": item}) for item in state["items"]]

graph.add_node("work", lambda state: {"results": [state["item"] * 2]})
graph.add_conditional_edges(lg.START, dispatch, ["work"])
graph.add_edge("work", lg.END)

print(sorted(graph.compile().invoke({"items": [1, 2, 3], "results": []})["results"]))
# [2, 4, 6]
```

`Send` 的payload必须是 `dict`：它是worker的完整输入，不是父状态的增量。

## 评估者-优化者

带质量闸门的循环：生成、评判，然后停下或再来一轮。递归上限是兜底，所以循环条件应当才是主出口。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value", "score": "last_value"})
graph.add_node(
    "write",
    lambda state: {"draft": state["draft"] + "x", "score": len(state["draft"]) + 1},
)
graph.add_edge(lg.START, "write")
graph.add_conditional_edges("write", lambda state: "write" if state["score"] < 3 else lg.END)

print(graph.compile().invoke({"draft": "", "score": 0}))      # {'draft': 'xxx', 'score': 3}
```

## 智能体

工具调用循环：模型决定、工具执行、模型再决定 —— 直到它不再要工具。

```python
import langgraph_rs as lg
from langgraph_rs.graph.message import add_messages
from langgraph_rs.prebuilt import ToolNode
from langchain_core.messages import AIMessage

def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b

def model(state):
    if not any(message.type == "tool" for message in state["messages"]):
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "add", "args": {"a": 2, "b": 3}, "id": "c1"}
        ])]}
    return {"messages": [AIMessage(content="the sum is 5")]}

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("tools", ToolNode([add]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "tools" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("tools", "model")

out = graph.compile().invoke({"messages": [("user", "2+3?")]})
print([message.type for message in out["messages"]])           # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)                             # the sum is 5
```

把 `model` 这个桩换成真实的 chat model，形状不变；加上 checkpointer，对话就能跨轮保留（见[记忆](memory.md)）。

## 下一步

- [状态与记忆](persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
- [Stores](persistence/stores.md) — 带命名空间与搜索的跨线程键值记忆
