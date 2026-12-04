# Visualize your graph

<p class="subtitle">Render the graph as Mermaid, PNG or DOT.</p>

`get_graph()` returns the static structure — node names, edges and branches — without running
anything. It renders to Mermaid text, a PNG, or a DOT file.

## From the builder to an image

`get_graph()` returns the structure the builder recorded; the drawing helpers turn it into Mermaid,
PNG or DOT.

```mermaid
flowchart LR
    builder["StateGraph<br/>nodes and edges"] --> compiled["compile()"]
    compiled --> structure["get_graph()<br/>nodes, edges, conditional edges"]
    structure --> mermaid["draw_mermaid()"]
    structure --> png["draw_mermaid_png()"]
    structure --> dot["draw_ascii() / to_json()"]
```

## Structure

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_node("double", lambda state: {"n": state["n"] * 2})
graph.add_edge(lg.START, "bump")
graph.add_conditional_edges("bump", lambda state: "double" if state["n"] < 3 else lg.END)
graph.add_edge("double", lg.END)

app = graph.compile()
structure = app.get_graph()
print(sorted(structure.nodes))
# ['__end__', '__start__', 'bump', 'double']
```

## Mermaid

`draw_mermaid()` returns the diagram LangGraph's `draw_mermaid()` produces, so it can be pasted into
any Mermaid renderer (GitHub, Notion, a docs page):

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_node("double", lambda state: {"n": state["n"] * 2})
graph.add_edge(lg.START, "bump")
graph.add_conditional_edges("bump", lambda state: "double" if state["n"] < 3 else lg.END)
graph.add_edge("double", lg.END)

mermaid = graph.compile().get_graph().draw_mermaid()
print(mermaid.splitlines()[0])          # ---
print("graph TD;" in mermaid)            # True
print("bump" in mermaid and "double" in mermaid)   # True
```

The rendering lists every node and the static edges between them. Conditional edges appear only where
they resolve to a single destination, exactly like LangGraph's renderer.

## PNG and DOT

`draw_png()` needs Graphviz's `dot` on `PATH`; without it the call fails with a message naming the
missing program. `draw_dot()` returns the DOT source for rendering elsewhere.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

print(hasattr(app, "draw_png"), hasattr(app, "draw_dot"))   # True True
```

## Subgraphs

`get_subgraphs()` lists the compiled subgraphs a graph embeds, so a diagram can be built recursively.

## Next steps

- [Thinking in the Graph API](../thinking-in-graph-api.md) — Five decisions that determine how a graph reads
- [Functional API](../functional-api.md) — Wrap ordinary functions with persistence, interrupts and streaming
- [Async](../async.md) — Await async nodes, run supersteps concurrently, and cancel safely
