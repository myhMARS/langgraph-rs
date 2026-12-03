# Graph API

A graph has three parts: **state** (the shared snapshot), **nodes** (functions that read it and
return writes) and **edges** (what runs next). This page covers all three, plus the two ways to
override routing (`Command`, `Send`).

## Graphs and super-steps

Execution moves in **super-steps**: every node scheduled in a step runs, its writes merge into the
state, and only then do the edges decide the next step. Nodes in one super-step run in parallel;
nodes in sequence take separate super-steps. The run ends when no node is scheduled.

That boundary is also what gets checkpointed, streamed and interrupted — so "pausing between
super-steps" is the same thing as "after the nodes of one step have merged".

## State

State is a set of named **channels**. A node never mutates the state; it returns *writes*, and the
engine merges each write into its channel according to that channel's rule.

```python
import langgraph_rs as lg

# dict form: channel name -> policy
graph = lg.StateGraph({
    "value": "last_value",   # default: the newest write wins
    "items": "append",       # list: each write is appended
    "total": "add",          # number: writes are summed
    "messages": "messages",  # LangChain message list, merged by id
})
```

The `TypedDict` + `Annotated` form works the same way:

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

class State(TypedDict, total=False):
    value: int                                  # last_value by default
    items: Annotated[list, operator.add]        # any callable works as a reducer
    total: Annotated[int, operator.add]

graph = lg.StateGraph(State)
```

Available policies: `last_value`, `any_value`, `ephemeral_value`, `untracked_value`, `topic`
(accumulating list), `append`, `add`, `messages`, `named_barrier`, `delta`,
`last_value_after_finish`, `overwrite`. A plain Python callable is used as a binary reducer
`(current, incoming) -> merged`.

### How a write is merged

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)

print(graph.compile().invoke({"items": ["a"]}))   # {'items': ['a', 'b']}
```

Two rules are worth internalising:

1. **The submitted input goes through the reducers too.** `invoke({"items": ["a"]})` folds `["a"]`
   through `append` starting from the channel's empty value, which is why an `add_messages` channel
   de-duplicates by id even in the first call.
2. **Writes to channels the schema does not declare are ignored** (for a declared schema), exactly
   like LangGraph. A `StateSchema::dynamic()` schema in Rust is permissive instead.

Aggregating channels start at their type's empty value, as in LangGraph: an unwritten
`Annotated[list, operator.add]` channel is `[]`, an `Annotated[int, operator.add]` is `0`.

### Messages

`messages` is the `add_messages` reducer: writes are appended and messages with an existing id are
replaced in place, while `RemoveMessage` deletes by id.

```python
import langgraph_rs as lg
from langgraph_rs.graph.message import add_messages, RemoveMessage
from langchain_core.messages import AIMessage

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("reply", lambda state: {"messages": [AIMessage(content="hi")]})
graph.add_edge(lg.START, "reply")
graph.add_edge("reply", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello")]})
print([m.type for m in out["messages"]])          # ['human', 'ai']
```

A node may return `{"messages": [RemoveMessage(id="…")]}` to delete a message, and
`{"messages": [existing_with_same_id]}` to replace one.

### Topics and barriers

- `topic` accumulates writes but can be read as a whole; `append` is the list form most graphs use.
- `named_barrier` waits until every named writer has written once — useful for fan-in joins.

### Input and output layers

A graph can declare a narrower input and output than its internal state:

```python
import langgraph_rs as lg

graph = lg.StateGraph({}, input_schema=["a"], output_schema=["b"])
graph.add_node("inc", lambda state: {"b": state["a"] + 1})
graph.set_entry_point("inc")
graph.set_finish_point("inc")

print(graph.compile().invoke({"a": 1, "c": 9}))   # {'b': 2}
```

`c` is dropped on the way in and the node's own channels are kept internally; only `b` is returned.

### Private channels

`private_schema=[...]` marks channels as internal: they are never returned by `invoke` and never
exposed in a snapshot's values.

## Edges

Nodes return writes; something has to decide what runs next. That is the edge layer.

### Static edges

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)
```

`START` and `END` are sentinels: edges from `START` are entry points (more than one means they run
in parallel), edges to `END` finish the branch.

### Conditional edges

The router is a pure function of the state that returns one destination, a list of destinations
(parallel), or a `Route`/`Send`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_node("stop", lambda state: state)

graph.add_conditional_edges("a", lambda state: "stop" if state["n"] >= 2 else "a")
graph.add_edge(lg.START, "a")
graph.add_edge("stop", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 2}
```

A third argument maps *symbolic* keys to real destinations, which keeps the router free of node
names:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_conditional_edges("a", lambda state: "go_b", {"go_b": "b"})
graph.add_edge(lg.START, "a")
graph.add_edge("b", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 2}
```

A route to a node that does not exist is dropped: the engine prints a warning on stderr (`routed to
unknown node ...; ignoring it`) and the run finishes with the writes it already has, matching
LangGraph.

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

graph = lg.StateGraph({"items": "append"})
graph.add_node("src", lambda state: {})
graph.add_node("w", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges("src", lambda state: [lg.Send("w", {"i": i}) for i in range(3)])
graph.add_edge(lg.START, "src")

print(graph.compile().invoke({"items": []}))      # {'items': [0, 1, 2]}
```

The fan-out tasks run in parallel and their writes merge through the reducers, so the order in the
final list is the reducer's order, not the completion order. `stream_mode="tasks"` reports each
task's start and end.

## Loops and the recursion limit

A graph that routes back to itself is a loop; the engine stops with `GraphRecursionError` once the
step budget is exhausted, reporting the state it reached. Raise the budget per run with
`config["recursion_limit"]`.

## Next steps

- [Persistence](persistence.md) — checkpoint what each super-step produced.
- [Interrupts](interrupts.md) — pause between super-steps and resume with the answer.
- [Subgraphs](subgraphs.md) — use a compiled graph as a node.