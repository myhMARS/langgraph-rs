# Define and update state

<p class="subtitle">Declare channels, reducers, messages and schema layers.</p>

State is a set of named channels with merge rules; a node returns writes and the engine folds them
into the channels. This page covers declaring channels, the built-in policies, messages, and the
input/output layers.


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

### DeltaChannel

`DeltaChannel` folds one batch per superstep and only writes a full snapshot every
`snapshot_frequency` updates:

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg
from langgraph_rs.channels import DeltaChannel

class State(TypedDict):
    items: Annotated[list, DeltaChannel(operator.add, list, snapshot_frequency=2)]

graph = lg.StateGraph(State)
graph.add_node("add", lambda state: {"items": [1]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
print(app.invoke({"items": []}, {"configurable": {"thread_id": "t"}}))
```

The reducer receives `(current, list_of_writes)` once per superstep, not once per node write.
Between snapshots the checkpoint omits the channel and stores the step's writes in
`delta_writes`; `get_state` / `get_state_history` replay them from the newest snapshot, and
`counters_since_delta_snapshot` reports `[updates, supersteps]`. Snapshots use LangGraph's
`_DeltaSnapshot` msgpack ext type 7, and SQLite/custom savers publish delta writes as write rows,
so a LangGraph reader can reconstruct the same value. The Python channel object also implements
`update`, `get`, `is_available`, and `checkpoint()` (returning `MISSING`).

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
- `add_edge([sources], target)` creates a `join:<sources>:<target>` barrier automatically; the target
  runs once, even when the sources finish in different supersteps.
- `NamedBarrierValueAfterFinish` uses the same seen-set, but stays unavailable until the graph
  finishes. Use it on a deferred join target:

```python
from typing import Annotated, TypedDict
from langgraph_rs.channels.named_barrier_value import NamedBarrierValueAfterFinish

class State(TypedDict):
    joined: Annotated[None, NamedBarrierValueAfterFinish(str, {"a", "b"})]
    value: int
```

The terminal checkpoint reports `joined=None`; before that the channel is absent from node input
and `stream_mode="tasks"` names the trigger `join:a+b:target`.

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

## How a write reaches a channel

A node returns a mapping of channel to value. Each value goes through that channel's rule, and only
then is the merged state visible to the next super-step.

```mermaid
flowchart LR
    node["node returns<br/>value + 1, items + [x]"] --> split{"per channel"}
    split --> last["last_value<br/>replace"]
    split --> append["append<br/>concatenate"]
    split --> add["add<br/>sum"]
    split --> msgs["messages<br/>merge by id"]
    last --> merged["merged state<br/>for the next step"]
    append --> merged
    add --> merged
    msgs --> merged
```

A channel that nobody wrote keeps its declared default, so a node reading state never sees a missing
key.

## Defaults

A channel's entry in the schema is either a merge policy or a literal default. With a literal, the
channel keeps last-value semantics and starts at that value until something writes to it:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": 0, "log": "append"})
graph.add_node("bump", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(app.invoke({}))                 # {'count': 1, 'log': []}
print(app.invoke({"count": 41}))      # {'count': 42, 'log': []}
```

A value in the input overrides the declared default. Reducer channels have their own starting value
(`[]` for `append` and `messages`, `0` for `add`), and nodes see it from the first super-step.

## Next steps

- [Build sequences, branches, and loops](control-flow.md) — Sequences, branches, loops and the recursion limit
- [Use Send and Command](send-command.md) — Route with a state update (`Command`) or fan out with `Send`
- [Configure nodes](nodes.md) — Runtime context, retries, timeouts, error handlers and caching
