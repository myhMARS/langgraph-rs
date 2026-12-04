# Workflows and agents

<p class="subtitle">Six orchestration shapes, each a complete program.</p>

Most graphs are one of six shapes. Each shape below is a complete, runnable program; select the one
that matches the control flow.

| Shape | Control flow | Use it when |
|---|---|---|
| Prompt chaining | Fixed sequence | Each step refines the previous one |
| Routing | Branch on a classification | Different inputs need different handlers |
| Parallelisation | Fan out, then merge | Independent subtasks can run together |
| Orchestrator-worker | Fan out with `Send`, merge results | The number of subtasks is decided at runtime |
| Evaluator-optimiser | Loop until a quality bar | Output can be judged and retried |
| Agent | Loop until the model stops calling tools | The next step depends on tool results |

## Six shapes, one API

Every shape below is built from the same three primitives: nodes, edges and a router.

```mermaid
flowchart TB
    subgraph chain["prompt chaining"]
        c1["draft"] --> c2["refine"] --> c3["finish"]
    end
    subgraph route["routing"]
        r0["classify"] --> r1["answer A"]
        r0 --> r2["answer B"]
    end
    subgraph parallel["parallelisation"]
        p0["split"] --> p1["worker 1"]
        p0 --> p2["worker 2"]
        p1 --> p3["merge"]
        p2 --> p3
    end
    subgraph loop["evaluator loop"]
        l1["draft"] --> l2["score"]
        l2 -->|"below threshold"| l1
    end
    subgraph agent["agent"]
        a1["model"] -->|"tool call"| a2["tool"]
        a2 --> a1
    end
```

## Prompt chaining

The simplest shape: each node's output is the next node's input.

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

Two super-steps, two writes. A step with recoverable failures takes a
[retry policy](fault-tolerance.md).

## Routing

A router reads the state and names the next node; `path_map` documents the allowed destinations
(an unknown name is an error, not a silent `END`).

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

## Parallelisation

Two edges from `START` schedule two nodes in the **same** super-step. A reducer combines their writes
into the shared channel.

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

Without a reducer, two writes to the same channel in one super-step raise `InvalidUpdateError` — that
is the guard against a lost update, not a bug.

## Orchestrator-worker

When the number of workers is only known at runtime, a router returns `Send` objects. Each `Send`
carries its own input, so workers do not share state until they merge.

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

The `Send` payload must be a `dict`: it is the worker's whole input, not a diff of the parent state.

## Evaluator-optimiser

A loop with a quality gate: generate, judge, and either stop or go round again. The recursion limit is
the backstop, so the loop condition should be the primary exit.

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

## Agent

The tool-calling loop: the model decides, the tools run, the model decides again — until it stops
asking for tools.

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

Swap the `model` stub for a real chat model and the shape does not change; add a checkpointer and the
conversation survives across turns ([Memory](memory.md)).

## Next steps

- [Thinking in the Graph API](thinking-in-graph-api.md) — Five decisions that determine how a graph reads
- [Graph API](graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](graph-api/checklist.md) — The decisions a working graph needs, as a checklist
