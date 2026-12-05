# Memory

<p class="subtitle">Short-term thread memory versus long-term store memory.</p>

Memory is two different things, and the documentation keeps them apart. **Short-term memory** is the
state of one thread — a conversation, a task in progress — kept by a checkpointer and restored on the
next `invoke` with the same `thread_id`. **Long-term memory** is data that outlives a thread — user
preferences, facts, cached results — kept by a store under a namespace.

The split is not cosmetic. A conversation that forgets yesterday is short-term memory used
deliberately; a profile that follows a user between conversations is long-term memory. Choosing the
wrong one produces either a leaked context or a conversation that cannot remember its own last turn.

## Two forms of memory

A checkpointer restores the state of one thread; a store answers questions about an entity that many
threads ask about.

<figure class="dg">
--8<-- "snippets/diagrams/mem-layers.svg"
<figcaption><strong>Figure 1.</strong> The thread's checkpointer restores state between invocations, while the store holds facts that any thread reads and writes.</figcaption>
</figure>

The left lane runs two invocations of one thread: the second starts from the checkpoint the first
wrote. The right lane shows two other threads reading and writing the same namespaced documents — no
checkpoint is involved, and nothing about the run is stored. A node may touch both lanes in one
super-step, which is the normal shape of a chat agent with a user profile.

## Short-term memory: the thread

A checkpointer stores the whole state, so messages accumulate exactly like any other channel. The
second invocation on a thread begins with the state the first left behind.

```python
import langgraph_rs as lg
from langgraph_rs.graph import MessagesState
from langchain_core.messages import AIMessage

def fake_model(state):
    # Stand-in for a chat model: echo the first thing the user said.
    history = [m.content for m in state["messages"] if m.type == "human"]
    return {"messages": [AIMessage(content=f"echo: {history[0]}")]}

graph = lg.StateGraph(MessagesState)
graph.add_node("model", fake_model)
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "memory"}}

app.invoke({"messages": [("user", "I am bob")]}, config)
out = app.invoke({"messages": [("user", "what is my name")]}, config)
print([m.content for m in out["messages"]])
# ['I am bob', 'echo: I am bob', 'what is my name', 'echo: I am bob']
```

The second call saw the first call's messages because the checkpointer restored the thread. Change
`thread_id` and the history starts empty. Messages are the common case, but every channel behaves the
same way: a checkpointer stores the whole state, not only the transcript.

Short-term memory ends when the thread ends. `delete_thread` removes it, `prune_thread` keeps the last
N checkpoints, and an in-memory saver loses all of it when the process exits.

## Long-term memory: the store

A store is keyed by a namespace rather than by a run. Values written by one thread are readable by the
next, and by a thread that starts on a different day.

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

first = app.invoke({"user": "ada", "known": 0}, {"configurable": {"thread_id": "t1"}})
second = app.invoke({"user": "grace", "known": 0}, {"configurable": {"thread_id": "t2"}})
print(first["known"], second["known"])          # 1 2
```

Two different threads, one growing count: the data lives in the store, not in either thread. The
`thread_id` values are irrelevant here — with no checkpointer, nothing about the runs is persisted.

Long-term memory also survives a thread deletion and a deploy, as long as the backend does. The price
is that nothing prunes it automatically: a store grows until `delete` or a TTL removes something.

## Using both in one graph

A graph compiled with both layers has a per-thread state and a shared store, and a node reads each
from its own place: `state` for the thread, `runtime.store` for the entity.

```python
import langgraph_rs as lg

def greet(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    seen = runtime.store.get(("users",), state["user"])
    return {"reply": f"hello {seen.value['name']}"}

graph = lg.StateGraph({"user": "last_value", "reply": "last_value"})
graph.add_node("greet", greet)
graph.add_edge(lg.START, "greet")
graph.add_edge("greet", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), store=lg.InMemoryStore())
first = {"configurable": {"thread_id": "t1"}}
second = {"configurable": {"thread_id": "t2"}}

print(app.invoke({"user": "ada", "reply": None}, first))    # {'reply': 'hello ada', ...}
print(app.invoke({"user": "ada", "reply": None}, second))   # {'reply': 'hello ada', ...}
```

Both calls print the same reply because the store is shared. The two threads keep separate state:
`get_state(first)` and `get_state(second)` return two independent snapshots. Conversation continuity
comes from the first layer, cross-conversation knowledge from the second.

## Choosing a memory layer

| Need | Layer | Choose when |
|---|---|---|
| Continue the same conversation | Checkpointer | Turns arrive as separate invocations on one thread |
| Resume an approval or an interrupt | Checkpointer | A run stops and must continue later |
| Show or replay what happened | Checkpointer | Each step must be inspectable after the fact |
| Recognise a user in a new conversation | Store | Data belongs to an entity, not to a run |
| Recall similar documents | Store with an index | Search is by meaning rather than by key |
| Cache a slow computation | Store, with a TTL | The value may be reused and may expire |
| Share facts between agents | Store | Several graphs read the same namespace |

A chat agent usually needs both: the checkpointer carries the transcript of the current thread, the
store carries the profile and any learned preference. A batch pipeline may need the checkpointer
alone; a stateless lookup service may need only the store.

## Keeping memory bounded

Short-term memory grows with the thread, long-term memory grows with the entities. Both need a policy.

- **Trim inside the node.** Keep a window of messages — for example the last twenty — and write the
  truncated list back to the `messages` channel.
- **Prune the chain.** `prune_thread(thread_id, keep_last)` drops the old checkpoints; time travel
  stops working before the cut.
- **Delete the thread.** `delete_thread(thread_id)` removes the chain, not the store.
- **Expire store items.** A backend with TTL support drops items after a deadline; otherwise call
  `delete` on the keys that are no longer needed.

Summarising older turns into one message is a state edit: write the summary through `update_state`,
or produce it in a node that replaces the window.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| A second thread remembers nothing | Each thread has its own chain | Move the fact to the store |
| Two users share context | Both runs used the same `thread_id` | Derive the thread id per conversation |
| A new conversation cannot greet the user by name | The name lived only in the thread state | Write it to the store on the first turn |
| The state grows without bound | Messages are appended and never trimmed | Keep a window, or prune the chain |
| Store data vanished after a restart | `InMemoryStore` is process-local | Use a persistent backend |
| `get_state` after `delete_thread` is empty | The chain was removed | Keep the thread, or accept the reset |
| Pruning broke a replay | The checkpoint was pruned | Prune only what time travel no longer needs |

## Next steps

- [Time travel](time-travel.md) — Inspect a thread's history, replay from a checkpoint, or fork it
- [Streaming](streaming.md) — Stream state updates, custom events, model tokens and tool calls
- [Event streaming](event-streaming.md) — A run object with typed projections instead of raw chunks
