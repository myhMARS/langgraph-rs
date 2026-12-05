# Workflows and agents

<p class="subtitle">Six orchestration shapes, each a complete program.</p>

Almost every graph is one of six shapes, and the shape is decided by a single question: what determines
the next step. A fixed sequence needs edges, a classification needs a router, independent subtasks need
a fan-out, a runtime-decided number of subtasks needs `Send`, a quality bar needs a loop with a judge,
and a model that calls tools needs the agent loop. Each shape below is a complete program on its own,
built from the same three primitives: nodes, edges and a router.

## The six shapes at a glance

The shapes differ in where the fan-out is and where the loop is, which is what the picture shows. The
table that follows names the control-flow question each one answers.

<figure class="dg">
--8<-- "snippets/diagrams/workflow-six-shapes.svg"
<figcaption><strong>Figure 1.</strong> The six shapes side by side: a chain has no branch, routing branches once, parallelisation fans out and joins, orchestrator-worker fans out at run time, and the last two differ in what the loop is waiting for.</figcaption>
</figure>

Reading the picture left to right, top to bottom: the chain is a single path, so every node sees the
previous node's write. Routing puts a decision in front of a small set of handlers and never returns.
Parallelisation splits, runs the branches in one super-step, and joins. Orchestrator-worker looks like
parallelisation but the fan-out is decided by the state, so the number of worker tasks is not visible
in the graph at all. The evaluator-optimiser and the agent are both loops; the difference is the exit —
the first exits when a score passes, the second exits when the model stops asking for tools.

| Shape | Control-flow question | Next step decided by |
|---|---|---|
| Prompt chaining | What comes after this step | A static edge |
| Routing | Which handler owns this input | A router over the input |
| Parallelisation | What can run at the same time | Several edges from one node |
| Orchestrator-worker | How many workers this input needs | A router returning `Send` objects |
| Evaluator-optimiser | Is the output good enough | A router over a score |
| Agent | Does the model want a tool | A router over the last message |

## Prompt chaining

Prompt chaining is a fixed sequence in which each node's output is the next node's input. It is the
cheapest shape to reason about: two nodes, two super-steps, two writes.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"text": "last_value"})
graph.add_node("clean", lambda state: {"text": state["text"].strip().lower()})
graph.add_node("shout", lambda state: {"text": state["text"] + "!"})
graph.add_edge(lg.START, "clean")
graph.add_edge("clean", "shout")
graph.add_edge("shout", lg.END)

print(graph.compile().invoke({"text": "  Hello  "}))     # {'text': 'hello!'}
```

A chain earns its keep when the steps are genuinely sequential: summarise, then translate, then format.
It stops being the right shape as soon as one step's output is not needed by the next, because the chain
then serialises work for no reason. A step with recoverable failures takes a
[retry policy](fault-tolerance.md).

## Routing

Routing classifies the input and sends it to one handler. The router reads the state and returns a key;
`path_map` documents the allowed keys, and a key outside the map fails the run instead of silently
ending it.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"kind": "last_value", "reply": "last_value"})
graph.add_node("billing", lambda state: {"reply": "invoice"})
graph.add_node("tech", lambda state: {"reply": "docs"})
graph.add_conditional_edges(
    lg.START,
    lambda state: state["kind"],
    {"billing": "billing", "tech": "tech"},
)
graph.add_edge("billing", lg.END)
graph.add_edge("tech", lg.END)

print(graph.compile().invoke({"kind": "tech", "reply": ""}))   # {'kind': 'tech', 'reply': 'docs'}
```

Two details matter in production. The router runs once per super-step, so it must be cheap and pure. And
the handlers must be mutually exclusive: a router that can return two keys at once is a fan-out, which
is the next shape.

## Parallelisation

Parallelisation fans out when the subtasks are known at build time. Two edges from `START` schedule two
nodes into the same super-step, and a reducer merges their writes.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"hits": lambda left, right: left + right})
graph.add_node("a", lambda state: {"hits": ["a"]})
graph.add_node("b", lambda state: {"hits": ["b"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

print(sorted(graph.compile().invoke({"hits": []})["hits"]))    # ['a', 'b']
```

The reducer is not optional. Two writes to a `last_value` channel in one super-step raise
`InvalidUpdateError`, which is the guard against a lost update rather than a bug: the engine refuses to
pick a winner when the program did not say how to merge.

## Orchestrator-worker

Orchestrator-worker is parallelisation with the number of workers decided at run time. A router returns
`Send` objects, and each `Send` carries the worker's whole input, so workers do not share state until
their writes merge.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "last_value", "results": lambda left, right: left + right})


def dispatch(state):
    return [lg.Send("work", {"item": item}) for item in state["items"]]


graph.add_node("work", lambda state: {"results": [state["item"] * 2]})
graph.add_conditional_edges(lg.START, dispatch, ["work"])
graph.add_edge("work", lg.END)

print(sorted(graph.compile().invoke({"items": [1, 2, 3], "results": []})["results"]))
# [2, 4, 6]
```

The payload is the worker's input, not a diff of the parent state: a dict arrives as the state, and a
scalar arrives as a scalar, which is why a worker that needs two fields should be sent a dict. Every
`Send` becomes one task in the same super-step, so the fan-out costs one step regardless of the number
of workers, and a reducer is required for the channel they all write.

## Evaluator-optimiser

The evaluator-optimiser is a loop with a quality gate: generate, judge, and either accept or go round
again. The gate is a router over the score, and the recursion limit is the backstop rather than the
exit.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value", "score": "last_value"})
graph.add_node(
    "write",
    lambda state: {"draft": state["draft"] + "x", "score": len(state["draft"]) + 1},
)
graph.add_edge(lg.START, "write")
graph.add_conditional_edges("write", lambda state: "write" if state["score"] < 3 else lg.END)

print(graph.compile().invoke({"draft": "", "score": 0}))      # {'draft': 'xxx', 'score': 3}
```

Two nodes per attempt is the right granularity when the generator and the judge are different calls: the
judge can be retried, cached or swapped without touching the generator. The loop condition belongs to
the state, so a run can be inspected and resumed at the gate.

## The agent loop

The agent loop is the shape that makes the next step depend on a model's decision. The model answers,
the tools run, the model answers again, until the model stops asking for tools.

<figure class="dg">
--8<-- "snippets/diagrams/workflow-agent-loop.svg"
<figcaption><strong>Figure 2.</strong> The agent loop: the model node decides between answering and calling a tool, the tool node appends its result, and the router after the model is the only exit.</figcaption>
</figure>

The picture has one branch and one cycle. `model` writes a message that may carry `tool_calls`; the
router after it sends the run to `tools` when that list is non-empty and to `END` when it is empty. The
`tools` node appends tool messages and hands control back to `model`, so the cycle is `model → tools →
model`. Every exit passes through the router, which is why the loop cannot run away: a model that stops
calling tools ends the run.

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages
from langgraph_rs.prebuilt import ToolNode


def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b


def model(state):
    if not any(message.type == "tool" for message in state["messages"]):
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "add", "args": {"a": 2, "b": 3}, "id": "c1"}
        ])]}
    return {"messages": [AIMessage(content="the sum is 5")]}


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("tools", ToolNode([add]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "tools" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("tools", "model")

out = graph.compile().invoke({"messages": [("user", "2+3?")]})
print([message.type for message in out["messages"]])           # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)                             # the sum is 5
```

The `model` function is a stub so the program runs without a model provider; swapping it for a real chat
model changes one function and no edge. Adding a checkpointer makes the conversation survive across
turns, which is the subject of [Memory](memory.md).

## Choosing a shape

The shapes compose: an agent can sit inside a routed handler, and a chain can end in an
evaluator-optimiser. The question is which one owns the control flow at the top.

| Situation | Shape | Why not the neighbours |
|---|---|---|
| The steps always run in the same order | Prompt chaining | Routing would add a decision nobody makes |
| Exactly one handler owns the input | Routing | A chain would run every handler |
| The subtasks are fixed and independent | Parallelisation | A chain would serialise them |
| The number of subtasks comes from the input | Orchestrator-worker | Parallelisation cannot express a variable fan-out |
| The output can be judged and improved | Evaluator-optimiser | A chain has no way back |
| The next step depends on a tool result | Agent | Any fixed shape would have to predict the model |

## What each shape costs

The shapes differ in what grows when the input grows, which is the practical way to choose between two
that both fit.

| Shape | Latency | Grows with | Failure surface |
|---|---|---|---|
| Prompt chaining | The sum of the steps | The number of steps | Any step, and a retry repeats the tail |
| Routing | One classification plus one handler | Nothing | The classifier's accuracy |
| Parallelisation | The slowest branch | The slowest branch | A merge conflict the reducer cannot settle |
| Orchestrator-worker | The slowest worker plus the dispatch | The input size | One failing worker, and the merge of all of them |
| Evaluator-optimiser | The number of attempts times the pair | The attempts needed | A judge that never passes |
| Agent | The number of tool rounds | The conversation | A loop that never stops asking for tools |

## Common pitfalls

| Pitfall | Symptom | Fix |
|---|---|---|
| A chain where one step does not need the previous output | Latency equals the sum of unrelated calls | Split the chain into a fan-out |
| A router with overlapping keys | Two handlers run and their writes collide | Make the handlers exclusive, or use a fan-out with a reducer |
| A parallel branch that writes `last_value` | `InvalidUpdateError` at run time | Declare a reducer on the channel |
| A `Send` payload that omits a field the worker reads | A `KeyError` inside the worker, once per task | Send the whole input the worker needs |
| An evaluator loop whose judge cannot fail the draft | The run ends at the recursion limit | Make the score reachable from the draft |
| An agent loop with no tool-call check | The model is called forever | Route on the last message's `tool_calls` |

## Next steps

- [Overview](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
- [Channels and reducers](../examples/channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
