# Build a retrieval agent

<p class="subtitle">The agent loop where the model decides whether to retrieve.</p>

A retrieval agent lets the model decide **whether** to search, instead of always searching first. The
graph is the agent loop from [Workflows and agents](../guides/workflows-and-agents.md) with a retriever
as its only tool.

The retriever below is a plain function over a small corpus, so the whole program runs without a model
or a vector store. Replacing `search` with a real retriever changes one function, not the graph.

## The graph

```mermaid
flowchart LR
    start(["START"]) --> model["model"]
    model --> need{"asked for a search?"}
    need -- yes --> search["search<br/>retriever tool"]
    search --> model
    need -- no --> finish(["END"])
```

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

CORPUS = {
    "superstep": "A superstep runs every scheduled node, merges the writes, then evaluates the edges.",
    "checkpoint": "A checkpoint stores channel values, pending tasks and metadata.",
}


def model(state):
    """Stand-in for a chat model: search once, then answer from the tool result."""
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[{
            "name": "search", "args": {"query": "superstep"}, "id": "c1",
        }])]}
    documents = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"based on 1 document: {documents[0]}")]}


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
print([message.type for message in out["messages"]])       # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)
# based on 1 document: A superstep runs every scheduled node, merges the writes, then evaluates the edges.
```

## Why the shape is this shape

- **The model decides.** A conditional edge after `model` keeps the search optional; a fixed
  `model → search → model` chain would search for every question.
- **The tool result is a message.** `ToolNode` appends a `ToolMessage`, so the next model call reads the
  retrieved text from the transcript like any other message.
- **One loop head.** Everything returns to `model`, which is what makes the recursion limit a real
  backstop.

## Swapping in a real retriever

`search` is the only part that knows about the corpus. A vector store version keeps the signature
(`query: str -> str`) and the graph is unchanged:

```python
def search(query: str) -> str:
    hits = index.search(query, k=3)          # your retriever
    return "\n\n".join(hit.page_content for hit in hits)
```

If the retriever can fail transiently, give the node a retry policy
([Fault tolerance](../guides/fault-tolerance.md)).

## Adding citations to the answer

Store the retrieved documents in the state as well as in the messages, then have the answering node
include them:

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

## Next steps

- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
- [LangGraph comparison](../comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
