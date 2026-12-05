# Subgraphs

<p class="subtitle">Use a compiled graph as a node, with its own namespace.</p>

A compiled graph is itself a node, which is the composition mechanism: a subgraph owns its own
channels, checkpoint namespace and interrupts, and the parent sees only what the boundary allows.

## A compiled graph as a node

A subgraph is a node whose body is another graph. It runs in its own namespace, so its checkpoints and
streamed chunks stay distinguishable from the parent's.

```mermaid
flowchart TB
    subgraph parent["parent graph"]
        start(["START"]) --> pre["prepare"]
        pre --> sub["node: research<br/>a compiled graph"]
        sub --> post["summarise"]
        post --> finish(["END"])
    end
    subgraph inner["research subgraph"]
        r1(["START"]) --> search["search"]
        search --> rank["rank"]
        rank --> r2(["END"])
    end
    sub --> r1
    r2 --> post
```

Streamed chunks from the subgraph arrive with the namespace `research`, which is how a caller can tell
parent events from child events.

## Compose two graphs

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 1}
```

The subgraph shares the channel names it declares: whatever it returns for `x` is merged by the
parent's reducer for `x`.

## Namespaces

Each subgraph run gets its own checkpoint namespace (`sub:<uuid>`). History and interrupts under the
parent can be drilled into per namespace, and a subgraph can be resumed without touching a sibling.

## Interrupts propagate

An `interrupt()` inside the subgraph pauses the **parent**: the parent's `next` points at the subgraph
node, and `Command(resume=...)` on the parent flows into the child.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)              # pauses
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

## Streaming through the boundary

`subgraphs=True` reports inner chunks with the subgraph's namespace:

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

for namespace, payload in outer.compile().stream(
    {"x": 0}, stream_mode="updates", subgraphs=True
):
    print(namespace, payload)
# ('sub:0c0f9bf3-…',) {'i': {'x': 1}}
# ()                  {'sub': {'x': 1}}
```

## Jumping back to the parent

A node inside a subgraph can return `Command(graph=PARENT)` to hand control to the parent graph, and
`Command(goto=...)` to choose the parent's next node.

## State mapping

The Rust builder also has `add_subgraph_mapped`, which maps differently-shaped parent and child states
explicitly. On the Python side, the two graphs share channel names, so keep the shapes aligned or map
inside a wrapper node.

## Rust

```rust
// excerpt: the runnable version is examples/subgraph/native_demo.rs
let inner = /* compiled graph */;
let outer = StateGraph::<State>::new().add_subgraph("sub", inner);
```

## Next steps

- [Parallelism](parallelism.md) — Supersteps, fan-out, joins and `Send`
- [State and memory](persistence/index.md) — Checkpoints for a thread, stores for data that outlives it
- [Checkpointers](persistence/checkpointers.md) — Save, inspect and resume a thread's state
- [Checkpointers](persistence/checkpointers.md) — Save, inspect and resume a thread's state
