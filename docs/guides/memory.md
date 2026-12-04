# Memory

<p class="subtitle">Short-term thread memory versus long-term store memory.</p>

Memory is two different things, and the docs keep them apart:

- **Short-term memory** is the state of one thread — a conversation, a task in progress. A
  checkpointer keeps it, and the next `invoke` on the same `thread_id` continues where the last one
  stopped.
- **Long-term memory** is data that outlives a thread — user preferences, facts, cached results. A
  store keeps it, namespaced and searchable across threads.

## Two memory layers

The checkpointer holds one thread's state; the store holds values that every thread reads. A thread
can use both at once.

```mermaid
flowchart LR
    subgraph turn["one thread"]
        s1["step 1"] --> s2["step 2"] --> s3["step 3"]
    end
    ckpt[("checkpointer<br/>state per thread")]
    store[("store<br/>namespaced values")]
    s1 -.->|write| ckpt
    s2 -.->|write| ckpt
    s3 -.->|write| ckpt
    s2 -.->|read / write| store
    other["another thread"] -.->|read| store
```

Pruning removes old super-steps from the checkpointer; the store is unaffected.

## Short-term: the thread remembers

```python
import langgraph_rs as lg
from langgraph_rs.graph import MessagesState
from langchain_core.messages import AIMessage

def fake_model(state):
    # Stand-in for a chat model: echo the first thing the user said.
    history = [m.content for m in state["messages"] if m.type == "human"]
    return {"messages": [AIMessage(content=f"you said: {history[0]}")]}

graph = lg.StateGraph(MessagesState)
graph.add_node("model", fake_model)
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "memory"}}

app.invoke({"messages": [("user", "I'm bob")]}, config)
out = app.invoke({"messages": [("user", "what is my name?")]}, config)
print([m.content for m in out["messages"]])
# ["I'm bob", "you said: I'm bob", 'what is my name?', "you said: I'm bob"]
```

The second call saw the first call's messages because the checkpointer restored the thread. Change
`thread_id` and the history starts empty.

Messages are the common case; any channel behaves the same way: a checkpointer stores the whole state,
not only the transcript.

## Long-term: the store remembers across threads

```python
import langgraph_rs as lg

def remember(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    return {"known": len(list(runtime.store.search(("users",))))}

graph = lg.StateGraph({"user": "last_value", "known": "last_value"})
graph.add_node("remember", remember)
graph.add_edge(lg.START, "remember")
graph.add_edge("remember", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"user": "ada", "known": 0}, {"configurable": {"thread_id": "t1"}}))
# {'user': 'ada', 'known': 1}
```

Run it again with a **different** `thread_id` and the counter keeps growing: the data lives in the
store, not in the thread.

## Combining both

`compile(checkpointer=..., store=...)` gives a graph both memories. The checkpointer covers the
conversation; the store covers what should survive it. See [Persistence](persistence/index.md) for
the two layers and [Stores](persistence/stores.md) for namespaces, search and backends.

## Pruning

Short-term memory grows with the thread. Options: keep a window (trim `messages` in a node), delete a
thread (`delete_thread`), or prune to the last N checkpoints (`prune_thread`). Long-term memory is
pruned with the store's own `delete`.

## Next steps

- [Time travel](time-travel.md) — Inspect a thread's history, replay from a checkpoint, or fork it
- [Fault tolerance](fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
