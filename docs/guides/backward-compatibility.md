# Backward compatibility

<p class="subtitle">Deploying a new graph version without breaking paused threads.</p>

A checkpoint outlives the code that wrote it. Deploying a new graph version while threads are paused or
half-way through is normal, so the effect of a change on an in-flight run should be explicit.

## A deploy meets a paused thread

The new code loads the stored values and runs the stored tasks. A change is safe when both still make
sense.

```mermaid
flowchart TB
    deploy["deploy a new graph version"] --> load["load the checkpoint"]
    load --> values{"values still fit<br/>the schema?"}
    values -- no --> migrate["migrate the stored values"]
    values -- yes --> tasks{"pending node names<br/>still registered?"}
    tasks -- no --> error["resume fails:<br/>node not registered"]
    tasks -- yes --> resume["resume and continue"]
    migrate --> resume
```

Values are data, node names are contract.

## What a checkpoint holds

A checkpoint stores three things: the **channel values** (the graph state), the **pending tasks** (the nodes
scheduled for the next super-step), and **metadata** (step, source, parents). A run resumes by loading
the values and executing the pending tasks — so a change is safe exactly when both still make sense.

## What each change does

Measured by pausing a thread on a node, swapping the graph, and resuming it:

| Change while a thread is paused | Result | What to do |
|---|---|---|
| Rename the **pending** node | `RuntimeError: node 'step' is not registered in this graph` | Keep node names stable, or migrate the thread first |
| Rename a node that already ran | Resumes normally — the old name is only in history | Nothing |
| Add a channel to the state schema | Resumes; the new channel gets its default | Nothing |
| Remove a channel | Resumes; the stored key is simply not read | Nothing |
| Add a downstream node | Resumes and continues into it | Nothing |
| Change a channel's reducer | Resumes, then the reducer sees the old value — mismatched types fail in *your* reducer | Migrate the stored values first |
| Change the interrupt's `response_schema` | A resume payload that no longer validates is rejected and the run stays paused | Migrate, or resume with a matching payload |

The rule behind the table: **values are data, node names are contract.** Everything that only touches
the shape of the state is additive and safe; anything that changes the identity of a pending task is
not.

## Migrating a paused thread

When a change is not safe by itself, rewrite the state before resuming. `update_state` writes through
the same channels as a node, so the checkpoint ends up consistent with the new code.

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
print(paused.get_state(config).values)          # {'draft': 'v1'}

upgraded = build_new().compile(checkpointer=saver)
upgraded.update_state(config, {"approved": False})   # fill the field the new code expects
print(upgraded.get_state(config).values)             # {'draft': 'v1', 'approved': False}

print(upgraded.invoke(lg.Command(resume="yes"), config))   # {'draft': 'yes', 'approved': True}
```

`update_state` also moves the pointer (`as_node=`), which re-routes a thread whose next node no longer
exists.

## Upgrade guidelines

1. **Treat node names as public.** Renaming one is a breaking change for any thread paused on it.
2. **Drain before a rename.** Let paused threads finish (or migrate them) before deploying.
3. **Prefer additive schema changes.** Adding a channel with a default is free; changing a channel's
   type or reducer is not.
4. **Version the thread, not the graph.** A new `thread_id` starts clean when a change cannot be
   reconciled.
5. **Keep the checkpointer's format stable.** Switching backends mid-thread requires exporting and
   re-importing; the payload is JSON, so it round-trips through any saver.

## Next steps

- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
- [Channels and reducers](../examples/channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
