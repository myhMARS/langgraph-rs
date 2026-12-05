# Build a retrieval agent

<p class="subtitle">The agent loop where the model decides whether to retrieve.</p>

A retrieval agent puts the search behind a tool and lets the model decide when to call it. The graph is
the standard agent loop — model, conditional edge, tool, back to model — and the stopping condition is
the absence of a tool call on the last message. A fixed `model → search → model` chain cannot express
that decision, which is why the edge is conditional.

## The problem

Answer a question from a small corpus, and search only when the model asks for a search. The program
uses a stand-in model and a lookup function, so the whole loop runs without a network, a vector store
or an API key; swapping either one later does not change the graph.

<figure class="dg">
--8<-- "snippets/diagrams/ex-rag-loop.svg"
<figcaption><strong>Figure 1.</strong> The model either calls the search tool or answers; the conditional edge reads the last message, <code>ToolNode</code> appends a tool message, and the second model call answers from it.</figcaption>
</figure>

The loop has one head. Every path that continues returns to `model`, and the only exit is the branch
that finds no tool call. That single head is what makes the recursion limit a meaningful backstop: a
model that keeps asking for searches runs out of super-steps instead of running forever.

## The program

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

CORPUS = {
    "superstep": "A superstep runs every scheduled node, merges the writes, then evaluates the edges.",
    "checkpoint": "A checkpoint stores channel values, pending tasks and metadata.",
}


def model(state):
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "search", "args": {"query": "superstep"}, "id": "c1"},
        ])]}
    found = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"based on 1 document: {found[0]}")]}


def search(query: str) -> str:
    """Look up one term in the corpus."""
    return CORPUS.get(query, "no match")


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("search", lg.prebuilt.ToolNode([search]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "search" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("search", "model")

out = graph.compile().invoke({"messages": [("user", "what is a superstep?")]})
print([message.type for message in out["messages"]])
print(out["messages"][-1].content)
```

```text
['human', 'ai', 'tool', 'ai']
based on 1 document: A superstep runs every scheduled node, merges the writes, then evaluates the edges.
```

The channel is `add_messages`, so every node appends to the transcript instead of replacing it. The
initial `("user", …)` tuple is accepted as a message shorthand. The router reads the last message and
returns `search` only when that message carries `tool_calls`; otherwise it returns `END`.

## The loop, step by step

| Super-step | Node | Decides | Writes |
|---|---|---|---|
| 1 | `model` | The question needs a lookup | An `AIMessage` with one `tool_call` and empty content |
| 1 | router on `model` | The message has a tool call | Routes to `search` |
| 2 | `search` | The tool returns the corpus entry | A `ToolMessage` with `status="success"` |
| 3 | `model` | A tool message exists, so answer | An `AIMessage` with the final text |
| 3 | router on `model` | No tool call | `END` |

`ToolNode` reads `tool_calls` from the last message, calls each tool by name with the arguments from the
call, and appends one `ToolMessage` per call. A failure inside a tool is reported as a `ToolMessage`
with `status="error"` when the node is built with `handle_tool_errors`; without it the exception reaches
the caller.

## The same graph in Rust

The native `ToolNode` holds `ToolDefinition` values, and a tool that needs the graph state uses
`with_state` — the counterpart of `InjectedState` on the Python side.

```rust
// examples/tools/native_demo.rs — a ToolNode and two tools against the native API.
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

The Rust example runs one `ToolNode` as the only node; the agent loop above adds the two pieces the
example omits: a model node before it and a conditional edge after it.

## Why the shape is this shape

- **The model decides.** A conditional edge after `model` keeps the retrieval optional. A fixed chain
  would search for every question, including the ones the model can answer from the prompt.
- **The tool result is a message.** `ToolNode` appends a `ToolMessage`, so the second model call reads
  the retrieved text from the transcript exactly like any other turn, with no separate channel to merge.
- **One loop head.** Every continuing path returns to `model`, so the recursion limit counts laps of the
  same loop and the stopping condition is one edge condition rather than a distributed one.

## Giving the answer citations

A retriever usually has to be quoted. Storing the retrieved documents in a channel next to the
transcript makes that possible without changing the loop.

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

With a real retriever the `search` node writes the documents it retrieved into `documents` and a
formatted tool message into the transcript; the answering node then cites from `documents` while the
model reads the transcript. If the retriever fails transiently, the node is the right place for a retry
policy — see [Fault tolerance](../guides/fault-tolerance.md).

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A fixed `model → search → model` chain | Every question is searched, including the ones already answerable | Route on `tool_calls` |
| A `messages` channel without `add_messages` | Each node replaces the transcript and the tool result disappears | Declare the channel with the `messages` reducer |
| Reading `state["messages"][-1]` before the model ran | The router sees the user message, which has no `tool_calls` | Route after the model node, not before it |
| A model stub with no stopping condition | The loop runs until the recursion limit | Answer once a tool message is present |
| A tool that raises without an error policy | The exception reaches the caller of `invoke` | Catch inside the tool, or build `ToolNode(..., handle_tool_errors=True)` |
| Returning a non-string tool result | The message content is whatever the tool returned, and the model sees its string form | Return text, or serialise the value in the tool |

## Next steps

- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
- [LangGraph comparison](../comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
