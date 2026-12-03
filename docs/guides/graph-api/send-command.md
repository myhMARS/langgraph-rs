# Use Send and Command

<p class="subtitle">Route with a state update (`Command`) or fan out with `Send`.</p>

Two ways to override routing: `Command` writes state and jumps in one return value, and `Send`
fans out one task per item with its own input.

## `Command`: update and jump at once

A node can return a `Command` to write state *and* choose the next node, instead of using an edge:

```python
import langgraph_rs as lg

def start(state):
    return lg.Command(update={"value": 1}, goto="b")

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", start)
graph.add_node("b", lambda state: {"value": state["value"] + 10})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 11}
```

`Command(goto=...)` also accepts a list, and `Command(graph=...)` jumps to a parent graph from inside
a subgraph.

## `Send`: fan out with per-task input

`Send` starts one task per item, each with its own input state — the way to map over a dynamic list.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})            # (1)!
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(                          # (2)!
    "src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

1. A channel written by several workers in one super-step needs a reducer; `append` concatenates.
2. The router returns one `Send` per item. Each carries `{"i": i}`, which becomes that worker's state.

!!! note "Order is the reducer's, not completion order"

    The fan-out tasks run in parallel and their writes merge through the reducers. `stream_mode="tasks"` reports each
task's start and end.

## Loops and the recursion limit

A graph that routes back to itself is a loop; the engine stops with `GraphRecursionError` once the
step budget is exhausted, reporting the state it reached. Raise the budget per run with
`config["recursion_limit"]`.

## `Command` in detail

`goto` takes a node name, a **list** of names (fan-out in the same step), or `END`. `update` is
applied before the jump, so the destination sees it.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("start", lambda state: lg.Command(update={"seen": ["start"]}, goto=["x", "y"]))
graph.add_node("x", lambda state: {"seen": ["x"]})
graph.add_node("y", lambda state: {"seen": ["y"]})
graph.add_edge(lg.START, "start")
graph.add_edge("x", lg.END)
graph.add_edge("y", lg.END)

print(sorted(graph.compile().invoke({"seen": []})["seen"]))   # ['start', 'x', 'y']
```

Without `goto`, a `Command` is just an update and the static edge is followed:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: lg.Command(update={"v": 1}))
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

print(graph.compile().invoke({"v": 0}))          # {'v': 1}
```

`Command(goto=lg.END)` ends the branch from inside the node, which is how a node decides "we are done"
without a router.

## `Send` in detail

The payload must be a JSON object — it becomes the worker's whole state, so there is nothing to merge
it with:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(lg.START, lambda state: [lg.Send("w", 5)])
graph.add_edge("w", lg.END)

try:
    graph.compile().invoke({"items": []})
except RuntimeError as error:
    print(error)      # ... Send toward `w` needs a JSON object arg, found `5`
```

Each `Send` is an independent task in the same super-step, so a hundred of them are a hundred parallel
tasks, not a loop.

## `Command` or `Send`?

| Situation | Use |
|---|---|
| The node knows where to go next, and the jump depends on what it just wrote | `Command(goto=...)` |
| The number of next tasks is decided at runtime (map over a list) | `Send(...)` per item |
| The next node is fixed | A plain edge |
| The next node depends on the state but nothing is written | A router (`add_conditional_edges`) |

Returning a `Command` from a **router** (rather than a node) is not supported here; LangGraph warns and
ignores it ([Compatibility](../../compatibility.md)).

## Next steps

- [Configure nodes](nodes.md) — retries, timeouts and caching.
- [Subgraphs](../subgraphs.md) — a compiled graph as a node.

- [Persistence](../persistence/index.md) — checkpoint what each super-step produced.
- [Interrupts](../interrupts.md) — pause between super-steps and resume with the answer.
- [Subgraphs](../subgraphs.md) — use a compiled graph as a node.
