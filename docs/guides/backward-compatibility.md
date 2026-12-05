# Backward compatibility

<p class="subtitle">Deploying a new graph version without breaking paused threads.</p>

A checkpoint outlives the code that wrote it. Deploying a new graph while threads are paused or half-way
through is normal, so the effect of each change on an in-flight run is worth stating explicitly. The
rule behind the whole page: **values are data, node names are contract**.

## A deploy meets a paused thread

A new process loads the stored values and executes the stored tasks. A change is safe exactly when both still
make sense to the new code.

<figure class="dg">
--8<-- "snippets/diagrams/compat-change-tree.svg"
<figcaption><strong>Figure 1.</strong> A deploy meets a paused thread: the checkpoint is loaded, the new schema decides how the stored values read, and a pending node that no longer exists fails the resume.</figcaption>
</figure>

Reading the diagram left to right: the values are read through the channels the new code declares, which is
why a schema change is mostly additive. The pending tasks are matched against the node names the new code
registers, which is why a rename is a breaking change for any thread paused on that node. Everything
downstream of the pause is not consulted until the thread moves again.

## What a checkpoint holds

Three things travel in a checkpoint, and each has a different tolerance for change.

| Part | Contents | Changes with |
|---|---|---|
| Channel values | The state at that super-step | Schema additions, removals and reducer changes |
| Pending tasks | The nodes scheduled for the next super-step | Node names and the graph's shape |
| Metadata | Step number, source, parent checkpoint | Nothing the graph declares |

A resume reads the values, looks up the pending tasks by name, and continues. Nothing in the checkpoint records
the graph's edges, which is why a change to the wiring after the pause is invisible to the thread.

## What each change does

Measured by pausing a thread on a node, swapping the graph, and resuming it.

| Change while a thread is paused | Result | What to do |
|---|---|---|
| Rename the **pending** node | The resume fails: ``node `review` failed: node `review` is not registered in this graph (failed after 1 attempt(s))`` | Keep node names stable, or migrate the thread first |
| Rename a node that has already run | Resumes normally; the old name survives only in history | Nothing |
| Add a channel to the declaration | Resumes; the channel stays unset until a node writes it | Nothing |
| Remove a channel from the declaration | Resumes; the stored value remains in the checkpoint and still appears in a dictionary state | Nothing, or migrate the thread |
| Change a channel's reducer | Resumes; the new reducer receives the stored value as its left side | Make the reducer tolerate the old shape |
| Add a node downstream of the pause | Resumes and continues into it | Nothing |
| Switch the checkpointer backend | The pause survives only if the checkpoint is exported and imported | `export_checkpoint`, then `import_checkpoint` |

A Rust graph compiled from a state struct fills a missing channel from `Default`, because the state type
deserialises into a struct. A Python graph that declares its state as a dictionary has no such fill: the key is
absent until a node writes it.

## Migrating a paused thread

`update_state` writes through the same channels a node would, so the checkpoint ends up consistent with the
new code before the resume happens.

```python
import langgraph_rs as lg


def build_old():
    graph = lg.StateGraph({"draft": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?")})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph


def build_new():
    graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?"), "approved": True})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph


saver = lg.InMemorySaver()
config = {"configurable": {"thread_id": "migrate"}}

paused = build_old().compile(checkpointer=saver)
paused.invoke({"draft": "v1"}, config)
print(paused.get_state(config).values)                 # {'draft': 'v1'}

upgraded = build_new().compile(checkpointer=saver)
upgraded.update_state(config, {"approved": False})     # fill the field the new code expects
print(upgraded.get_state(config).values)               # {'draft': 'v1', 'approved': False}

print(upgraded.invoke(lg.Command(resume="yes"), config))
# {'draft': 'yes', 'approved': True}
```

`update_state` accepts the config or the thread id, and it also moves the pointer when `as_node` is given,
which is how a thread whose next node no longer exists is redirected.

## Moving a thread to another saver

A backend switch is a copy, not a migration of the format. `export_checkpoint` produces a JSON document and
`import_checkpoint` reads it into any saver that implements the port; the pause, the values and `next` survive
the round trip.

```python
import json

import langgraph_rs as lg

graph = lg.StateGraph({"draft": "last_value"})
graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?")})
graph.add_edge(lg.START, "review")
graph.add_edge("review", lg.END)

source = lg.InMemorySaver()
app = graph.compile(checkpointer=source)
config = {"configurable": {"thread_id": "orig"}}
app.invoke({"draft": "v1"}, config)

document = app.export_checkpoint("orig")
print(len(json.dumps(document)))                 # a JSON document, not a binary blob

target = lg.InMemorySaver()
moved = graph.compile(checkpointer=target)
moved.import_checkpoint("copy", document)

print(moved.get_state("copy").values)            # {'draft': 'v1'}
print(moved.get_state("copy").next)              # ('review',)
print(moved.invoke(lg.Command(resume="yes"), {"configurable": {"thread_id": "copy"}}))
# {'draft': 'yes'}
```

The copy keeps the pause rather than the history: the imported document is one checkpoint, so a history read
on the target thread returns what was exported and no earlier rows.

## Upgrade guidelines

1. **Treat node names as public.** Renaming one is a breaking change for any thread paused on it.
2. **Drain before a rename.** Let paused threads finish, or migrate them, before the new names are deployed.
3. **Prefer additive schema changes.** A new channel costs nothing; removing one leaves the value in the
   checkpoint, and changing a reducer leaves the old value as the reducer's input.
4. **Version the thread, not the graph.** When a change cannot be reconciled, a new `thread_id` starts clean.
5. **Keep the checkpointer reachable under the same keys.** A different backend needs an export and an import,
   and the new saver must be reachable from the deployed host before the switch.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Renaming a node during a deploy | Paused threads fail on resume | Drain or migrate first |
| Changing an interrupt's payload shape | A client sends the old answer to a node expecting a new one | Version the payload, or accept both |
| Assuming a removed channel disappears | The value is still in the checkpoint | Migrate, or ignore the extra key |
| Switching sqlite for postgres mid-thread | The new backend has no rows for the thread | Export and import the checkpoint |
| Relying on `Default` for a Python dict state | The key is absent | Write the value, or check with `.get` |
| Treating a failed resume as a corrupt checkpoint | The graph, not the data, is usually the cause | Read the error: it names the node |

## Next steps

- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
- [Functional API](functional-api.md) — Wrap ordinary functions with persistence, interrupts and streaming
