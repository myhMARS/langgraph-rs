# Build checklist for the Graph API

<p class="subtitle">The decisions a working graph needs, as a checklist.</p>

A working graph needs six decisions. This page is the checklist form of
[Thinking in the Graph API](../thinking-in-graph-api.md): each item names the page that covers it and the
mistake it prevents.

## The checks in order

The six checks follow the order a graph is built: state, schema layers, control flow, data routing,
node options, persistence.

```mermaid
flowchart LR
    c1["state"] --> c2["input/output<br/>schemas"]
    c2 --> c3["control flow"]
    c3 --> c4["routing<br/>with data"]
    c4 --> c5["node options"]
    c5 --> c6["persistence<br/>and visibility"]
    c6 --> done["compile and run"]
```

## 1. State

| Question | Decision | Page |
|---|---|---|
| Which channels exist? | One per value that two nodes share | [Define and update state](state.md) |
| What merges parallel writes? | A reducer for every channel written twice in one super-step | [Define and update state](state.md) |
| What is the value before any write? | A default, so a reader never sees a missing key | [Define and update state](state.md) |
| Is some state internal? | A private channel, or `input`/`output` schema layers | [Define and update state](state.md) |

**The mistake it prevents:** `InvalidUpdateError` at runtime, or a `KeyError` on a channel nobody wrote
yet.

## 2. Input and output schemas

| Question | Decision | Page |
|---|---|---|
| Does the caller see the whole state? | Declare `output=` if not | [Define and update state](state.md) |
| Can the caller pass a partial state? | An `input=` schema with defaults | [Define and update state](state.md) |

## 3. Control flow

| Question | Decision | Page |
|---|---|---|
| Fixed order? | `add_edge` | [Build sequences, branches, and loops](control-flow.md) |
| Branch on state? | `add_conditional_edges` + `path_map` | [Build sequences, branches, and loops](control-flow.md) |
| Can a loop spin forever? | An exit condition, plus the recursion limit as a backstop | [Build sequences, branches, and loops](control-flow.md) |
| Several entry points? | An edge from `START` per entry | [Graph API overview](index.md) |

## 4. Routing with data

| Question | Decision | Page |
|---|---|---|
| Update the state *and* jump in one step? | `Command(update=..., goto=...)` | [Use `Send` and `Command`](send-command.md) |
| One task per item, decided at runtime? | `Send("node", payload)` | [Use `Send` and `Command`](send-command.md) |
| Reuse a compiled flow? | A subgraph node | [Subgraphs](../subgraphs.md) |

## 5. Node options

| Question | Decision | Page |
|---|---|---|
| Can this call fail transiently? | `retry_policy=` with an explicit `retry_on` | [Configure nodes](nodes.md) |
| Can it hang? | `timeout=` on an **async** node | [Configure nodes](nodes.md) |
| Is there a fallback? | `error_handler=` | [Configure nodes](nodes.md) |
| Is it expensive and pure? | `cache_policy=` + `compile(cache=...)` | [Configure nodes](nodes.md) |

## 6. Persistence and visibility

| Question | Decision | Page |
|---|---|---|
| Must a run resume after a crash? | `compile(checkpointer=...)` + `thread_id` | [Checkpointers](../persistence/checkpointers.md) |
| Cross-thread data? | `compile(store=...)` | [Stores](../persistence/stores.md) |
| Human in the loop? | `interrupt()` + `Command(resume=...)` | [Interrupts](../interrupts.md) |
| Progress for a UI? | `stream` or `stream_events` | [Streaming](../streaming.md), [Event streaming](../event-streaming.md) |
| A diagram for review? | `get_graph().draw_mermaid()` | [Visualize your graph](visualize.md) |

## Verifying it

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "last_value", "total": "last_value"})
graph.add_node("sum", lambda state: {"total": sum(state["items"])})
graph.add_edge(lg.START, "sum")
graph.add_edge("sum", lg.END)

app = graph.compile()
print(sorted(app.get_graph().nodes))              # every node the diagram will show
print(app.invoke({"items": [1, 2, 3], "total": 0}))   # {'items': [1, 2, 3], 'total': 6}
```

Two checks catch most mistakes before they reach a test: the node list (did every node get wired?) and a
small end-to-end input (does every channel get a value?).

## Next steps

- [Define and update state](state.md) — Declare channels, reducers, messages and schema layers
- [Build sequences, branches, and loops](control-flow.md) — Sequences, branches, loops and the recursion limit
- [Use Send and Command](send-command.md) — Route with a state update (`Command`) or fan out with `Send`
