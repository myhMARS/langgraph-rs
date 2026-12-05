# Define and update state

<p class="subtitle">Declare channels, reducers, messages and schema layers.</p>

State is the shared memory of a run: a set of named **channels**, each carrying its own merge rule. A
node never mutates state; it returns writes, and the engine folds every write into its channel. This
page covers the policies, the reducer set, message handling, barriers, and the schema layers that
decide what enters and leaves a graph.

## Channels are the unit of state

A channel is one named slot of the state plus the rule that decides how a write lands in it, and every
policy answers the same two questions: what happens when several writes arrive in one super-step, and
what a node reads back on the next one.

<figure class="dg">
--8<-- "snippets/diagrams/state-write-merge.svg"
<figcaption><strong>Figure 1.</strong> One node returns a mapping of channel to value; the engine splits it per channel, each channel applies its own rule to that step's batch of writes, and the merged value becomes the state of the next super-step.</figcaption>
</figure>

Reading the diagram left to right: the node writes four channels in one return value, the engine never
lets the node touch the stored state, and the split happens by channel name. Each channel receives the
whole batch of writes addressed to it during the step, which is why `last_value` can reject two writers
while `append` accepts any number. The merged map is published once, after every task of the step has
returned, so no task observes a half-written state.

The policies differ only in those two answers:

| Policy | Write rule (one super-step) | Read back |
|---|---|---|
| `last_value` | Exactly one write; a second one is an error | The most recent value |
| `any_value` | Any number of writes, the last one wins | The most recent value |
| `ephemeral_value` | One write by default (`guard=True`) | The value, for one step only |
| `untracked_value` | One write by default (`guard=True`) | The value, never checkpointed |
| `topic` | Flattens array writes, keeps the current step | The step's values, or absent |
| `topic_accumulate` | Flattens array writes into the running list | Everything written so far |
| `append` | Concatenates array writes | The running list, starting at `[]` |
| `add` | Sums numeric writes | The running sum |
| `messages` | Merges by `id`, honours removal markers | The message list |
| `delta` | Calls the reducer once with the batch | The folded value |
| `last_value_after_finish` | Like `last_value` | Only once the graph finishes |
| `named_barrier` | Collects writer names until all arrived | `true` or the names seen (Rust); `None` once open (Python) |

## The channel policies

Every policy above is spelled the same way in both languages: a string in the Python schema mapping, a
builder method on `StateSchema` in Rust. The Rust enum carries the same names, so the table is the
shared vocabulary.

| Python schema value | Rust declaration | Underlying channel |
|---|---|---|
| `"last_value"` | `.last_value("x")` | `Channel::LastValue` |
| `"any_value"` | `.any_value("x")` | `Channel::AnyValue` |
| `"ephemeral_value"` | `.ephemeral_value("x")` | `Channel::EphemeralValue { guard }` |
| `"untracked_value"` | `.untracked_value("x")` | `Channel::UntrackedValue { guard }` |
| `"topic"` | `.topic("x")` | `Channel::Topic { accumulate: false }` |
| `"topic_accumulate"` | `.topic_accumulate("x")` | `Channel::Topic { accumulate: true }` |
| `"append"` | `.with_reducer("x", reducers::append())` | `Channel::Reducer` |
| `"add"` | `.with_reducer("x", reducers::add())` | `Channel::Reducer` |
| `"messages"` | `.with_reducer("x", reducers::messages())` | `Channel::Reducer` |
| `"delta"` | `.delta("x", reducers::append_batch())` | `Channel::Delta` |
| `"last_value_after_finish"` | `.last_value_after_finish("x")` | `Channel::LastValueAfterFinish` |
| channel object | `.named_barrier("x", ["a", "b"])` | `Channel::NamedBarrierValue { names }` |

Two consequences are worth stating early. First, there is no `overwrite` policy: writing past a reducer
is a property of the write, not of the channel, and the Rust side spells it `NodeOutput::replace`.
Second, a barrier is a channel in Rust and an object in Python, because a barrier needs the set of
writer names rather than a fixed merge function.

```python
import langgraph_rs as lg

graph = lg.StateGraph({
    "value": "last_value",   # one writer per super-step
    "items": "append",       # list, folded across steps
    "total": "add",          # number, summed
    "messages": "messages",  # chat history, merged by id
})
graph.add_node("bump", lambda state: {
    "value": state["value"] + 1,
    "items": ["bump"],
    "total": 10,
})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

print(graph.compile().invoke({"value": 0, "items": [], "total": 0, "messages": []}))
```

The same schema in the `TypedDict` form, which is what a LangGraph program usually looks like:

```python
import operator
from typing import Annotated, TypedDict

import langgraph_rs as lg


class State(TypedDict, total=False):
    value: int                            # last_value by default
    items: Annotated[list, operator.add]  # any callable is a reducer
    total: Annotated[int, operator.add]


graph = lg.StateGraph(State)
graph.add_node("bump", lambda state: {"total": 1})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)
print(graph.compile().invoke({"items": [], "total": 41}))
```

An `Annotated` channel with a callable reducer starts from the empty value of its type, so `total`
starts at `0` and `items` at `[]` even before anything writes to them. A `last_value` channel with no
annotation and no literal default has no starting value at all: it appears in the state only after
something writes it, so a node that reads it earlier needs a default in the schema.

## Which channel policy for which job

The choice is driven by two questions: how many writers address the channel in one step, and whether
the value should survive the step.

| Job | Policy | Choose when |
|---|---|---|
| A result that one node overwrites each step | `last_value` | Writes are serialised by the edges |
| A flag several parallel branches may set | `any_value` | Any branch may win and the value does not accumulate |
| A transcript, a log, a list of results | `append` | Every write adds an element |
| A counter or a running sum | `add` | Writes are numbers |
| Chat history | `messages` | Items are messages with ids and deletions matter |
| A scratch value read by the next node only | `ephemeral_value` | The value must not leak past the next step |
| A large object that must not enter checkpoints | `untracked_value` | The value is rebuilt on every run |
| One fold per step instead of one per write | `delta` | The reducer wants the batch |
| A value published only at the end | `last_value_after_finish` | Intermediate reads would be misleading |
| A join that waits for named writers | `named_barrier` | Several branches must finish before one node runs |

`topic` is the LangGraph default for a channel that should be visible for exactly one step; most graphs
that want to keep values want `append` instead.

## Reducers: built-in, callables and deltas

A reducer is a binary function: current value, incoming write, merged value. The built-in set covers
the common shapes, and any function of that shape can be a reducer.

| Reducer | Behaviour | Starting value |
|---|---|---|
| `reducers::append()` / `"append"` | Concatenates arrays | `[]` |
| `reducers::append_batch()` | Flattens a step's list of writes | `[]` |
| `reducers::add()` / `"add"` | Adds numbers, integer result when exact | Derived from the first write |
| `reducers::messages()` / `"messages"` | Merges messages by `id` | `[]` |

The `append_batch` variant exists because the two channel families call their reducer differently. A
`Reducer` channel folds the step's writes one at a time, so `append` sees `["x"]` and then `["y"]`. A
`delta` channel calls the reducer **once per super-step** with the list of writes, so the reducer must
flatten that list itself.

```python
import langgraph_rs as lg


def keep_max(current, incoming):
    return max(current, incoming)


graph = lg.StateGraph({"total": keep_max})
graph.add_node("fast", lambda state: {"total": 3})
graph.add_node("careful", lambda state: {"total": 7})
graph.add_edge(lg.START, "fast")
graph.add_edge(lg.START, "careful")
graph.add_edge("fast", lg.END)
graph.add_edge("careful", lg.END)

print(graph.compile().invoke({"total": 0}))      # {'total': 7}
```

`DeltaChannel` folds the accumulated value with a reducer that receives the batch:

```python
import operator

import langgraph_rs as lg
from langgraph_rs.channels import DeltaChannel


def extend(current, batch):
    """One call per super-step; `batch` is every write of that step."""
    for write in batch:
        current = current + write
    return current


graph = lg.StateGraph({"items": DeltaChannel(extend, list)})
graph.add_node("one", lambda state: {"items": [1]})
graph.add_node("two", lambda state: {"items": [2]})
graph.add_edge(lg.START, "one")
graph.add_edge("one", "two")
graph.add_edge("two", lg.END)

print(graph.compile().invoke({}))                # {'items': [1, 2]}
print(graph.compile().invoke({"items": [0]}))    # {'items': [0, 1, 2]}
```

A plain `operator.add` is the wrong reducer for a delta channel: it concatenates the batch as a nested
list (`[[1], [2]]`) instead of flattening it. The `append_batch` reducer in Rust exists for exactly this
shape.

## Messages and `add_messages`

The `messages` reducer is `add_messages`: writes are appended, a message sharing an id replaces the
stored one in place, and a removal marker deletes by id.

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import RemoveMessage, add_messages

graph = lg.StateGraph({"messages": add_messages})
graph.add_node("reply", lambda state: {"messages": [AIMessage(content="hi", id="m2")]})
graph.add_edge(lg.START, "reply")
graph.add_edge("reply", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello")]})
print([message.type for message in out["messages"]])      # ['human', 'ai']
```

Removal and replacement use the same channel. A node returns a `RemoveMessage` to delete one id, and a
message carrying an existing id to overwrite that entry:

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import REMOVE_ALL_MESSAGES, RemoveMessage

graph = lg.StateGraph({"messages": "messages"})
graph.add_node("fix", lambda state: {
    "messages": [
        RemoveMessage(id=state["messages"][0].id),   # delete the first message
        AIMessage(content="replacement", id="m2"),   # replace or append by id
    ]
})
graph.add_edge(lg.START, "fix")
graph.add_edge("fix", lg.END)

out = graph.compile().invoke({"messages": [("user", "hello"), ("ai", "hi")]})
print([(message.type, message.content) for message in out["messages"]])
```

`RemoveMessage(id=REMOVE_ALL_MESSAGES)` clears the whole list. On the Rust side the same marker is
`RemoveMessage::new(id)` converted with `to_value()`, and the channel is
`.with_reducer("messages", reducers::messages())`.

Deleting an id that is not in the list is an error on both sides, not a no-op: the reducer refuses to
remove something it cannot find.

## Barriers and joins

A barrier channel opens only after every named writer has written to it once. It is the primitive
behind a fan-in join, and the builder can install one automatically.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b1", lambda state: {"seen": ["b1"]})
graph.add_node("b2", lambda state: {"seen": ["b2"]})
graph.add_node("j", lambda state: {"seen": ["j"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b1")
graph.add_edge("b1", "b2")
graph.add_edge(["a", "b2"], "j")        # barrier: j waits for both sources
graph.add_edge("j", lg.END)

print(graph.compile().invoke({"seen": []}))      # {'seen': ['a', 'b1', 'b2', 'j']}
```

The list form of `add_edge` is what makes the join wait. Two separate `add_edge("a", "j")` and
`add_edge("b2", "j")` calls do not: `j` then runs once per super-step in which a parent fires, so an
unequal-length branch runs the join twice. The barrier is the difference between "runs when a parent
is ready" and "runs when all parents are done".

The barrier channel is named `join:<sources>:<target>`, with the sources joined by `+`, and that name
is the task trigger reported by `stream_mode="tasks"`:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"seen": "append"})
graph.add_node("a", lambda state: {"seen": ["a"]})
graph.add_node("b", lambda state: {"seen": ["b"]})
graph.add_node("j", lambda state: {"seen": ["j"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], "j")
graph.add_edge("j", lg.END)

app = graph.compile()
for chunk in app.stream({"seen": []}, stream_mode="tasks"):
    if "triggers" in chunk:
        print(chunk["name"], chunk["triggers"])
```

A hand-built barrier is a channel object in Python and a schema method in Rust. What it contributes is
timing: the channel opens once every named writer wrote, and the value it exposes is `None`, so a node
learns that the barrier fired from the fact that it runs rather than from what the channel holds.

```python
import langgraph_rs as lg
from langgraph_rs.channels import NamedBarrierValue

graph = lg.StateGraph({
    "joined": NamedBarrierValue(str, {"a", "b"}),
    "order": "append",
})
graph.add_node("a", lambda state: {"joined": "a", "order": ["a"]})
graph.add_node("b", lambda state: {"joined": "b", "order": ["b"]})
graph.add_node("join", lambda state: {"order": ["join"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", "join")
graph.add_edge("b", "join")
graph.add_edge("join", lg.END)

print(graph.compile().invoke({"order": []}))
# {'joined': None, 'order': ['a', 'b', 'join']}
```

The finish-time variant, `NamedBarrierValueAfterFinish`, uses the same seen set but opens only when the
graph finishes, which makes it a marker for the terminal checkpoint rather than a gate for a node.

## Input, internal and output layers

A graph can declare three different views of the same channels: what callers may submit, what the run
keeps internally, and what the run returns.

<figure class="dg">
--8<-- "snippets/diagrams/state-schema-layers.svg"
<figcaption><strong>Figure 2.</strong> The input layer filters what a caller may submit, the internal state keeps every declared channel plus the private ones, and the output layer decides what the run returns.</figcaption>
</figure>

The layers are filters on the same merged state, applied at different boundaries. The input filter runs
once, before the first super-step; the output filter runs once, after the last one. Private channels are
excluded from both, so they are writable and readable inside the graph and invisible outside it.

| Layer | Python | Rust | What it decides |
|---|---|---|---|
| Input | `input_schema=["a"]` | `.with_input_channels(["a"])` | Keys accepted from the caller |
| Output | `output_schema=["b"]` | `.with_output_channels(["b"])` | Keys returned by `invoke` |
| Private | `private_schema=["b"]` | `.with_private_channels(["b"])` | Keys never returned or persisted |

```python
import langgraph_rs as lg

graph = lg.StateGraph({}, input_schema=["a"], output_schema=["b"])
graph.add_node("inc", lambda state: {"b": state["a"] + 1})
graph.set_entry_point("inc")
graph.set_finish_point("inc")

print(graph.compile().invoke({"a": 1, "c": 9}))   # {'b': 2}
```

`c` is dropped on the way in, and the node's own writes stay internal; only `b` reaches the caller.

Private channels are the right place for a value a node computes for its own next step, such as a plan
or a scratch buffer:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"question": "last_value", "plan": "last_value"}, private_schema=["plan"])
graph.add_node("plan", lambda state: {"plan": ["lookup", "answer"]})
graph.add_node("answer", lambda state: {"question": state["question"] + " -> answered"})
graph.add_edge(lg.START, "plan")
graph.add_edge("plan", "answer")
graph.add_edge("answer", lg.END)

app = graph.compile()
print(app.invoke({"question": "why"}))            # {'question': 'why -> answered'}
```

## Defaults

A channel entry is either a merge policy or a literal default. A literal keeps last-value semantics and
gives the channel a starting value until something writes to it.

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

A submitted value overrides the declared default, and reducer channels start from their own empty
value: `[]` for `append` and `messages`, `0` for an `Annotated[int, operator.add]`. In Rust the typed
state's `Default` implementation plays the same role for channels that a checkpoint does not carry, and
`StateSchema::default_values()` lists the defaults the schema itself declares.

### Where a reducer channel gets its starting value

A reducer needs a value to fold into, and there are three ways to give it one — they differ in whether
the channel exists before the first write.

**The annotation's type seeds it.** In a `TypedDict`, `Annotated[list, reducer]` starts at `[]`,
`Annotated[int, reducer]` at `0`, `Annotated[dict, reducer]` at `{}`: the channel is constructed from
the annotated type, which is what LangGraph's `BinaryOperatorAggregate` does. A channel that has no
JSON form (`Annotated[set, …]`) gets no default, because the engine's state is JSON.

```python
import operator
from typing import Annotated, TypedDict

import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


class State(TypedDict, total=False):
    items: Annotated[list, operator.add]   # starts at []
    total: Annotated[int, merge_max]       # starts at 0
    note: str                              # last value, starts absent


graph = lg.StateGraph(State)
graph.add_node("noop", lambda state: {})
graph.add_edge(lg.START, "noop")
graph.add_edge("noop", lg.END)

print(graph.compile().invoke({}))           # {'items': [], 'total': 0}
```

Exactly six annotated types carry a seed, and the seed is always that type's zero value:

| Annotation | Seeded with |
|---|---|
| `Annotated[int, reducer]` | `0` |
| `Annotated[float, reducer]` | `0.0` |
| `Annotated[bool, reducer]` | `False` |
| `Annotated[str, reducer]` | `""` |
| `Annotated[list, reducer]` | `[]` |
| `Annotated[dict, reducer]` | `{}` |

Everything else starts with no value at all: `Annotated[Optional[int], …]`, `Annotated[tuple, …]`,
`Annotated[frozenset, …]`, and any class type — the channel is absent from a snapshot until something
writes to it. A dataclass or Pydantic **field default is not consulted either**: `total: Annotated[int,
merge_max] = 5` still starts at `0`, which is LangGraph's rule as well — its `BinaryOperatorAggregate`
initialises from the type, not from the field.

**The input seeds it.** A submitted value folds through the reducer first, so passing `{"total": 10}`
is how a run starts from a number the caller chose rather than the type's zero.

**The schema can seed any JSON value.** The internal channel form `{"__reducer__": fn, "__default__":
value}` is what the `Annotated` expansion above compiles to, and the builder accepts it directly, which
is the only Python spelling for a non-zero start:

```python
import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


graph = lg.StateGraph({
    "total": {"__reducer__": merge_max, "__default__": 100},
    "items": {"__reducer__": lambda left, right: left + right, "__default__": ["seed"]},
})
graph.add_node("noop", lambda state: {})
graph.add_edge(lg.START, "noop")
graph.add_edge("noop", lg.END)

print(graph.compile().invoke({}))       # {'items': ['seed'], 'total': 100}
```

In Rust the same thing is a builder call on the reducer: `reducers::append().with_default(json!(["seed"]))`
passed to `StateSchema::with_reducer`.

A **callable reducer in a mapping schema has no starting value at all**: `{"total": merge_max}` leaves
`total` absent until a node writes it, so a node that reads it must fall back — and a literal such as
`{"total": 0}` is a *last-value* channel with a default, not a reducer. The two behaviours side by
side:

```python
import langgraph_rs as lg


def merge_max(left, right):
    return max(left, right)


graph = lg.StateGraph({"total": merge_max, "items": "append"})
graph.add_node("bump", lambda state: {"total": state.get("total", 0) + 1, "items": ["x"]})
graph.add_edge(lg.START, "bump")
graph.add_edge("bump", lg.END)

app = graph.compile()
print(app.invoke({}))                       # {'items': ['x'], 'total': 1}
print(app.invoke({"total": 10}))            # {'items': ['x'], 'total': 11}
```

## The same rules in Rust

The Rust state is a struct, the schema is a trait method, and a node returns `Result<NodeOutput>`.
Reducers are the same functions, reached through `reducers::`:

```rust
// examples/state_reducers/native_demo.rs — the schema and its channels.
use langgraph_rs::{NodeOutput, Reducer, State, StateGraph, StateSchema, reducers};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DemoState {
    items: Vec<String>,
    total: i64,
    note: String,
}

impl State for DemoState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .with_reducer("items", reducers::append())
            .with_reducer(
                "total",
                Reducer::new(|current: &Value, incoming: &Value| {
                    let left = current.as_i64().unwrap_or(0);
                    let right = incoming.as_i64().unwrap_or(0);
                    Ok(json!(left.max(right)))
                }),
            )
            .last_value("note")
    }
}
```

That schema comes from the compiled example `examples/state_reducers/native_demo.rs`, where `left` and
`right` run in one super-step and both write `items` and `total`; the merged result is two appended
items and the larger total. Three Rust-specific rules follow from it:

- `StateSchema::new()` is strict: a write to an undeclared channel is an error, not a silent drop.
- `StateSchema::dynamic()` accepts any channel and treats it as `last_value`; `JsonState` uses it.
- A state value must serialize to a JSON object, so a newtype or an enum cannot be graph state.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Two writers on a `last_value` channel in one step | `InvalidUpdateError` in Python, `Error::ConcurrentUpdate` in Rust | Declare a reducer, or serialise the writers with edges |
| Writing an undeclared channel | Dropped silently by a Python schema; `UnknownChannel` with `StateSchema::new()` | Declare the channel, or use `dynamic()` deliberately |
| Removing a message id that is absent | The `messages` reducer fails the step | Check the id, or keep the messages in state |
| Reading a non-accumulating `topic` on the next step | The value is gone | Use `topic_accumulate` or `append` |
| A `delta` reducer written for single writes | It receives the batch and nests lists | Flatten the batch (`append_batch` in Rust) |
| Expecting the submitted input to replace a channel | It is folded through the reducer as a write | Start from the empty value the reducer expects |
| Bypassing a reducer from Python | The binding does not implement the overwrite write | Use a channel whose reducer accepts the value |

## Next steps

- [Build sequences, branches, and loops](control-flow.md) — Sequences, branches, loops and the recursion limit
- [Use Send and Command](send-command.md) — Route with a state update (`Command`) or fan out with `Send`
- [Configure nodes](nodes.md) — Runtime context, retries, timeouts, error handlers and caching
