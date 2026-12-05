# Subgraphs

<p class="subtitle">Use a compiled graph as a node, with its own namespace.</p>

A compiled graph is itself a node, which is the composition mechanism: a subgraph owns its own
channels, checkpoint namespace and interrupts, and the parent sees only what the boundary allows. A
large workflow becomes several small graphs that are tested, versioned and reused on their own.

Composition is how a team keeps a graph readable. The parent states the phases — prepare, research,
summarise — and each phase is a graph with its own nodes, its own tests and its own history.

## A compiled graph as a node

A subgraph is a node whose body is another graph. It runs in its own namespace, so its checkpoints and
streamed chunks stay distinguishable from the parent's.

<figure class="dg">
--8<-- "snippets/diagrams/subgraph-boundary.svg"
<figcaption><strong>Figure 1.</strong> The parent schedules the child as one node; the child runs its own nodes under its own namespace, and only the channels it changed cross the boundary.</figcaption>
</figure>

The parent's `research` node is one task, even though the child runs two steps. The child's checkpoints
live under `research:<task id>`, and its streamed chunks carry that namespace. The two dashed arrows are
the only data paths: the input the parent hands down, and the channel writes the child publishes back.

## Composing two graphs

Passing a compiled graph to `add_node` registers it as a node. The child is compiled before the parent,
so it can be invoked and tested on its own.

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

The parent treats the child as one super-step. The child may take three steps internally; from the
parent's point of view the node was scheduled and then wrote its channels.

## State at the boundary

Parent and child share channel **names**, not objects. The parent sends its state in, the child reads
whatever its own schema declares, and the parent merges whatever the child changed.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1, "y": 5})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 1} — y is not a parent channel
```

The child wrote both `x` and `y`; the parent declares only `x`, so `y` never appears in the parent's
state. The reverse is also true: a channel the child does not declare is invisible to it even when the
parent carries it.

Because the names are shared, two graphs with different shapes need a mapping step. On the Python side
that step is a wrapper node that translates before and after the child. The Rust builder has
`add_subgraph_mapped`, which takes an input closure `Fn(&S) -> Result<Sub>` and an output closure
`Fn(&Sub, &S) -> Result<NodeOutput>` and performs the same translation without a wrapper graph.

## Namespaces

A child run gets its own checkpoint namespace, derived from the parent namespace, the node name and the
task id. Every child checkpoint is stored under it, so histories of two sibling subgraphs never mix.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": state["x"] + 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
app.invoke({"x": 0}, {"configurable": {"thread_id": "ns"}})
print([name for name, _ in app.get_subgraphs()])     # ['sub']
```

`get_subgraphs()` yields `(namespace, graph)` pairs for the direct children; `recurse=True` walks
deeper. Reading a child's state uses its namespace in the config, and a child can be resumed without
touching a sibling.

## Interrupts through the boundary

An `interrupt()` inside the child pauses the **parent**: the parent's `next` points at the subgraph
node, and `Command(resume=…)` on the parent flows into the child.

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
app.invoke({"answer": None}, config)              # pauses; next is ("sub",)
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

The parent must own the checkpointer. The child inherits the parent's saver at compile time, so it does
not need one of its own; a child compiled with its own saver keeps it.

## Streaming through the boundary

`subgraphs=True` reports inner chunks with the child's namespace and outer chunks with the empty
namespace. Without the flag the child's chunks are dropped and the parent reports only the child
node's own write.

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
# ('sub:…',) {'i': {'x': 1}}
# ()          {'sub': {'x': 1}}
```

In Rust the flag is `RunConfig::with_stream_subgraphs(true)`, and the chunk arrives as
`StreamChunk::Subgraph { namespace, chunk }` wrapping the child's own variant.

## Jumping back to the parent

A node inside a child can hand control to the parent: `Command(graph=PARENT, goto=…)` in Python, and
`NodeOutput::goto_parent(node)` in Rust. The write lands in the parent's state and the named parent
node is scheduled.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})

def jump(state):
    return lg.Command(graph=lg.Command.PARENT, goto="after")

inner.add_node("j", jump)
inner.add_edge(lg.START, "j")
inner.add_edge("j", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_node("after", lambda state: {"x": 99})
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 99}
```

The jump skips the rest of the child and resumes the parent at `after`. A `goto` that names a node
missing from the parent is a routing error, not a silent no-op.

## From Rust

`add_subgraph` takes the child as an `Arc<CompiledGraph<S>>`; the child is built and compiled first, and
the parent then schedules it by name.

```rust
// excerpt: examples/subgraph/native_demo.rs
.add_subgraph("scaled", child())
.set_entry_point("dispatch")
.add_edge("worker", "reduce")
.add_edge("reduce", "scaled")
.set_finish_point("scaled")
```

`add_subgraph_mapped` is the differently-shaped variant: its input closure builds the child state from
the parent, and its output closure turns the child state back into parent writes.
`CompiledGraph::subgraphs()` returns the direct children, `subgraph_states(thread)` returns the latest
state of every child namespace, and `subgraph_namespace(parent, name, task_id)` builds the namespace
string when a caller needs to address a child directly.

!!! warning "One stale doc comment"
    `add_subgraph`'s own doc comment says a nested interrupt surfaces as a node failure. The shared
    `run_subgraph` path implements child pause and resume, and the test suite covers the mapped form,
    so treat that sentence as stale rather than as a limitation.

## Choosing how to compose

| Need | Shape | Choose when |
|---|---|---|
| Reuse a graph in several parents | `add_node(name, compiled)` | The same phase appears in more than one workflow |
| Give a phase its own history and tests | Subgraph | The phase is complex enough for its own file |
| Different parent and child state shapes | `add_subgraph_mapped`, or a wrapper node | The two graphs do not share channel names |
| Pause inside a phase and answer from the parent | Subgraph + parent checkpointer | The pause belongs to the phase, but the caller is one level up |
| One flat graph | Direct nodes | The workflow has fewer than about ten nodes |

A subgraph costs a boundary: state mapping, a namespace and one extra schema to keep in sync. A flat
graph costs a longer file. Splitting at a phase that is tested on its own is usually worth the
boundary; splitting every helper is not.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| The parent state misses a child value | The parent does not declare that channel | Add the channel, or map it in a wrapper node |
| `get_state` shows only the parent | The child has its own namespace | Read with the child's `checkpoint_ns` |
| A child interrupt never pauses the parent | The parent was compiled without a checkpointer | Give the parent a saver |
| Child chunks are missing | `subgraphs` defaults to false | Enable it on the run |
| The child ignores the parent's saver | A child compiled with its own saver keeps it | Compile the child without a saver to inherit the parent's |
| `Command(graph=PARENT)` raises a routing error | The `goto` names an unknown parent node | Use a node the parent declares |
| Editing the child changes the parent's wiring | `compile()` froze the parent with the old child | Rebuild the parent after the child changes |

## Next steps

- [Parallelism](parallelism.md) — Supersteps, fan-out, joins and `Send`
- [Fault tolerance](fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
