# Visualize your graph

<p class="subtitle">Render the graph as Mermaid, PNG or DOT.</p>

A compiled graph knows its nodes, its static edges and its routing declarations, so it can describe itself
without running anything. The drawing helpers turn that description into Mermaid text, a Graphviz DOT
document or a PNG image, which makes the structure reviewable in a pull request, a notebook or a design
document.

## From the compiled graph to a picture

Rendering is a read-only step: the compiled graph produces a structure description, and each renderer turns
that description into one artefact.

<figure class="dg">
--8<-- "snippets/diagrams/viz-render-pipeline.svg"
<figcaption><strong>Figure 1.</strong> A compiled graph is read once into a structure description, and three renderers turn it into Mermaid text, a DOT document or PNG bytes.</figcaption>
</figure>

Nothing in the pipeline executes a node or touches a checkpoint. The structure description lists the nodes
in declaration order, the static edges, the conditional edges with their declared targets, the retry and
pause annotations, and the subgraphs. The Mermaid renderer keeps that shape as text; the DOT renderer keeps
it as a graph description for Graphviz; the PNG path is the DOT document piped through `dot`.

That order explains the failure modes: a graph that was never compiled has no structure to render, a
Mermaid document is only as complete as the declared routing, and the PNG step fails when Graphviz is not
installed. Text and DOT rendering never need an external program.

## The structure behind the picture

`get_graph()` returns the structure description that the renderers consume. It is a langchain-core graph
object with `nodes`, `edges` and `to_json()`.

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
print(structure.to_json()["edges"])
```

The node list includes the synthetic `__start__` and `__end__` markers, because the edges already refer to
them. `to_json()` is the same information as plain data, which is the form to diff in a test or to post to
a service that draws its own diagram.

## Mermaid text

`to_mermaid()` renders the graph as a Mermaid `graph TD` document. The output is deliberately mechanical:
one node per line, `START` and `END` as pills, static edges as solid arrows, and a router node for every
conditional edge.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("check", lambda state: {"n": 1})
graph.add_node("publish", lambda state: {"n": 2})
graph.add_node("fix", lambda state: {"n": 3})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges(
    "check",
    lambda state: "ok" if state["n"] < 2 else "bad",
    {"ok": "publish", "bad": "fix"},
)
graph.add_edge("publish", lg.END)
graph.add_edge("fix", lg.END)

mermaid = graph.compile().to_mermaid()
print(mermaid)
```

Four things in that output carry information a plain diagram would lose:

| Piece of output | What it means |
|---|---|
| `%% langgraph-rs graph` | The first line identifies the renderer |
| `n_check_router_0{"router"}` | The router is drawn as its own node, so one conditional edge is visible |
| the dash arrow labelled with the key | The declared `path_map` key becomes the edge label |
| `retry x3` / `pause before` | Node labels carry the retry budget and the interrupt hooks |

A conditional edge **without** a `path_map` is drawn as a router node with no outgoing edges and a comment
naming the possible targets, because the renderer cannot know what a state-dependent router will return.
Declaring a map therefore improves the picture as well as the error messages.

`get_graph().draw_mermaid()` is a second renderer with a different grammar: it emits the `---` front-matter
block that Mermaid configuration uses, keeps the synthetic start and end nodes, and draws one dashed edge
per declared branch target instead of a router node. It is the form to paste into a tool that expects a
LangGraph-style diagram; `to_mermaid()` is the form that mirrors this library's own routing model.

## DOT and PNG

`draw_dot()` returns a Graphviz DOT document, and `draw_png()` pipes that same document through `dot`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("bump", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
app = graph.compile()

dot = app.draw_dot()
print(dot.splitlines()[0])                 # digraph langgraph_rs {
print('"bump"' in dot)                     # True

try:
    png = app.draw_png()
except RuntimeError as error:
    print("no graphviz:", error)           # draw_png requires Graphviz `dot` on PATH: …
else:
    print("png bytes:", len(png), png[:4])  # b'\x89PNG'
```

DOT is the interchange format: it renders in any Graphviz viewer, it survives a copy into a document, and
it needs no Python package to produce. The PNG path is the convenience wrapper for a tool that wants an
image, and it is the only one with an external dependency — `dot` must be on `PATH`, and the error names the
missing program when it is not.

The DOT document keeps the same annotations as the Mermaid text: `retry x3` in a node label, `pause before`,
and dashed edges labelled with the `path_map` key. Error edges appear as dotted edges labelled `on error`.

## A worked example

This example combines the pieces: a retry policy, a mapped branch, an error edge and a pause hook, rendered
as Mermaid text.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node(
    "check",
    lambda state: {"n": state["n"] + 1},
    retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)),
)
graph.add_node("publish", lambda state: {"n": state["n"]})
graph.add_node("fix", lambda state: {"n": 0})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges(
    "check",
    lambda state: "ok" if state["n"] > 0 else "bad",
    {"ok": "publish", "bad": "fix"},
)
graph.add_edge("publish", lg.END)
graph.add_edge("fix", lg.END)

app = graph.compile(interrupt_before=["publish"])
mermaid = app.to_mermaid()

print("retry x3" in mermaid)          # True — the retry policy is on the node label
print("pause before" in mermaid)      # True — the interrupt hook is on the node label
print('|"ok"|' in mermaid)            # True — the path_map key labels the edge
print('"fix"' in mermaid)             # True — the mapped target is a real node
```

Read the result as a review artefact. `check` announces that a failure is retried three times, `publish`
announces that the graph stops before it, and the router shows both declared outcomes with their keys. A
reviewer can check the shape of the graph from the text without opening the code, which is the reason to
keep the rendering in a test.

The same graph with a DOT renderer and a PNG attempt:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("check", lambda state: {"n": state["n"] + 1})
graph.add_node("publish", lambda state: {"n": state["n"]})
graph.add_edge(lg.START, "check")
graph.add_conditional_edges("check", lambda state: "publish", {"publish": "publish"})
graph.add_edge("publish", lg.END)

app = graph.compile()
print('label="publish"' in app.draw_dot())     # True
try:
    app.draw_png()
except RuntimeError as error:
    print("skip the image:", error)
```

## Subgraphs and xray

A subgraph is a node in the parent graph, so the parent rendering shows the node name and stops there.
`get_graph(xray=True)` expands one level, and `get_subgraphs()` returns the compiled children themselves.

```python
import langgraph_rs as lg

child = lg.StateGraph({"v": "last_value"})
child.add_node("inner", lambda state: {"v": state["v"] + 1})
child.set_entry_point("inner")
child.set_finish_point("inner")

parent = lg.StateGraph({"v": "last_value"})
parent.add_subgraph("sub", child.compile())
parent.add_edge(lg.START, "sub")
parent.add_edge("sub", lg.END)
app = parent.compile()

print([name for name, _ in app.get_subgraphs()])     # ['sub']
print("subgraph" in app.get_graph(xray=True).draw_mermaid())   # True
```

The xray rendering keeps the child's nodes inside a Mermaid `subgraph` block and prefixes their ids with
the namespace separator, so a node named `inner` inside `sub` appears as `sub\3ainner`. That prefix is the
same namespace the checkpointer uses, which makes the picture a debugging aid for a paused nested run as
well as a design document.

## Which output for which job

| Output | Method | Use it for | Needs |
|---|---|---|---|
| Mermaid text | `to_mermaid()` | Reviewing routing in a pull request or a Markdown page | Nothing |
| LangGraph-style Mermaid | `get_graph().draw_mermaid()` | Pasting into a tool that expects the LangGraph grammar | langchain-core |
| DOT | `draw_dot()` | Rendering anywhere Graphviz runs, diffing the structure | Nothing |
| PNG | `draw_png()` | An image in a document or a chat message | Graphviz `dot` on `PATH` |
| JSON | `get_graph().to_json()` | Asserting the structure in a test | langchain-core |
| Subgraph list | `get_subgraphs()` | Walking a composed graph recursively | Nothing |

## The same calls in Rust

Rust exposes the renderers as methods on `CompiledGraph`, and the compilation step does not change: the
graph is read, not run.

| Call | Returns | Notes |
|---|---|---|
| `to_mermaid()` | `String` | `graph TD` document with router nodes and annotations |
| `to_dot()` | `String` | `digraph langgraph_rs` document |
| `to_ascii()` | `String` | Compact map for a terminal |
| `draw_png()` | `Result<Vec<u8>>` | Runs `dot`; fails with a message naming Graphviz |
| `graph_spec()` | `Value` | Nodes and edges as JSON |
| `node_names()` | `impl Iterator<Item = &str>` | Declaration order |
| `subgraphs()` | `&IndexMap<String, Arc<CompiledGraph<S>>>` | Direct children only |

Two differences matter when porting a script. `to_ascii()` has no Python counterpart, and it is the only
renderer meant for a terminal rather than a document. `graph_spec()` is the JSON description; the Python
equivalent is `get_graph().to_json()`, and the two do not share a schema, so a test that asserts on one does
not port to the other without rewriting the assertions.

The compiled example set does not include a visualization example, so no Rust snippet is shown here: the
methods above are the whole surface, and they take no arguments.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Rendering a graph that was never compiled | No structure to read | Render `compile()` output, not the builder |
| A conditional edge missing from a Mermaid picture | The router has no `path_map`, so its targets are unknown | Declare the map, or read the router comment |
| `draw_png` fails on a CI machine | Graphviz `dot` is not installed | Render DOT and convert in a separate step, or install Graphviz |
| Comparing two Mermaid strings in a test | Node ids and order are stable, whitespace is not trivial to match | Assert on substrings, or compare `to_json()` |
| Expecting a subgraph to be expanded | A subgraph is one node in its parent | Use `get_graph(xray=True)` or `get_subgraphs()` |
| Rendering as a way to validate the graph | Rendering reads the graph; it does not check the wiring | Compile the graph; validation happens there |
| Treating the picture as run state | The rendering never executes a node | Read a checkpoint for the state of a run |

## Next steps

- [Overview](../persistence/index.md) — Checkpoints for a thread, stores for data that outlives it
- [Checkpointers](../persistence/checkpointers.md) — Save, inspect and resume a thread's state
- [Stores](../persistence/stores.md) — Cross-thread key/value memory with namespaces and search
