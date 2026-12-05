# Interrupts

<p class="subtitle">Pause inside a node, inspect the state, resume with an answer.</p>

`interrupt()` pauses a run and hands a value to the caller. Resuming passes a value back, which becomes
the return value of `interrupt()`; the node then runs again from the **top**, with the answer
available. Human approval, an edit before continuing, and a form filled in mid-run all use this one
mechanism.

An interrupt does not unwind the graph like a failure. It is a scheduled pause: the engine records the
pending task, writes a checkpoint, and ends the invocation. The thread stays alive, and a later call
continues it. The Python API reports the pause in the returned state; the Rust API reports it as
`Err(Error::Interrupt)`, and the Rust section below reads it.

## The pause and resume round trip

`interrupt()` raises inside the node; the engine checkpoints and returns the payload to the caller, and
the next invocation on the same thread re-runs the node with the answer in hand.

<figure class="dg">
--8<-- "snippets/diagrams/interrupt-roundtrip.svg"
<figcaption><strong>Figure 1.</strong> The first invocation stops at the super-step boundary with a paused checkpoint; the resume re-runs the interrupted node and continues with the answer.</figcaption>
</figure>

The upper lane is one invocation: the run starts, a node calls `interrupt()`, the engine writes a
checkpoint whose `next` still lists that node, and the caller receives the payload. The lower lane is
the next invocation on the same thread: the node runs again, the same call returns the answer instead
of raising, and the following nodes execute. Nothing runs between the two lanes, which is why the
paused checkpoint is the only bridge.

## A single interrupt

Two requirements: the graph must be compiled with a checkpointer, and every run needs a `thread_id`,
because the paused state lives on a thread.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

In Python, the return value of the first invocation is the state as it stood, plus an `__interrupt__`
key holding the payload. That key is the only sign the run paused: the exception the node raised never
escapes to the caller.

Without a checkpointer the pause still happens — the payload comes back the same way — but there is
nowhere to continue from, so the resume fails:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # no checkpointer
print(app.invoke({"answer": None}))                    # {'answer': None, '__interrupt__': [...]}

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

## What resume does to the node

The answer is not injected at the point of the call from outside; the node executes again, and the
`interrupt()` call returns the value this time. Work before the call therefore runs twice.

```python
import langgraph_rs as lg

calls = []

def review(state):
    calls.append("ran")                 # a side effect before the pause
    answer = lg.interrupt("approve?")
    return {"answer": answer}

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("review", review)
graph.add_edge(lg.START, "review")
graph.add_edge("review", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "twice"}}

app.invoke({"answer": None}, config)               # pauses
print(len(calls))                                  # 1
app.invoke(lg.Command(resume="yes"), config)       # resumes
print(len(calls))                                  # 2 — the node ran again
```

The rule that follows: **keep side effects before an interrupt idempotent**, or move them into an
earlier node that commits before the pause. A send, a payment or a file write inside a node that later
interrupts happens on every resume.

The alternative pattern is two nodes. `prepare` performs the side effect and returns its result; the
super-step commits that write. `review` then interrupts, and because it only reads the prepared state,
re-running it costs nothing.

## Several interrupts in one node

Each `interrupt()` call pauses once, and resume values are consumed in call order. A node that asks
two questions resumes twice.

```python
import langgraph_rs as lg

def ask_twice(state):
    first = lg.interrupt("first?")
    second = lg.interrupt("second?")
    return {"log": [first, second]}

graph = lg.StateGraph({"log": "append"})
graph.add_node("n", ask_twice)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "two"}}

app.invoke({"log": []}, config)                    # pauses on "first?"
app.invoke(lg.Command(resume="A"), config)         # pauses on "second?"
print(app.invoke(lg.Command(resume="B"), config))  # {'log': ['A', 'B']}
```

Interrupt ids are derived from the node, the task and whether the call was already answered, so two
parallel `Send` tasks that interrupt do not collide and their answers are routed back to the right
task.

## Resuming with a state update

`Command` carries both halves: a state patch and the resume value. The patch is merged before the
node continues, which is how a reviewer edits the draft and approves it in one step.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value", "note": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "update"}}

app.invoke({"answer": None, "note": None}, config)          # pauses
print(app.invoke(lg.Command(update={"note": "edited"}, resume="yes"), config))
# {'answer': 'yes', 'note': 'edited'}
```

The update is ordinary state merging, so a channel with a reducer follows the reducer. The resume
value reaches the node through `interrupt()`'s return, not through the state.

## Static breakpoints

`compile(interrupt_before=[...])` and `interrupt_after=[...]` pause without an `interrupt()` call. No
payload is produced and no node needs to know about the breakpoint.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": 1})
graph.add_node("b", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), interrupt_before=["b"])
config = {"configurable": {"thread_id": "breakpoint"}}

print(app.invoke({"v": 0}, config))       # {'v': 1} — "b" did not run
snapshot = app.get_state(config)
print(snapshot.next)                      # ('b',) — the pending node
print(snapshot.interrupts)                # () — a static pause has no payload
print(app.invoke(None, config))           # {'v': 2} — continues and finishes
```

A static pause and a human interrupt look different on the snapshot: a static pause sets `next` and
leaves `interrupts` empty, while `interrupt()` fills `interrupts` and sets `snapshot.interrupted`. A
resume with `None` input continues a static pause; a `Command(resume=…)` answers a human one.

## Inspecting a paused run

`get_state` reports what would run next, which payload is pending, and which tasks are in the paused
super-step.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "inspect"}}
app.invoke({"answer": None}, config)

snapshot = app.get_state(config)
print(snapshot.next)          # ('ask',) — what the resume will run
print(snapshot.interrupted)   # True
print(snapshot.interrupts)    # (Interrupt(value='approve?', …),)
print(snapshot.values)        # {'answer': None} — the state at the pause
print(snapshot.tasks)         # the paused task, with its own interrupt list
```

`snapshot.tasks` lists the paused super-step's tasks, including the siblings that completed before the
interrupt, in declaration order. A task that interrupted reports its own interrupts, which is how a
consumer finds the one approval among several parallel branches.

## Interrupts through a subgraph

An interrupt raised in a child graph pauses the parent: the parent's `next` points at the subgraph
node, and `Command(resume=…)` on the parent flows into the child.

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)                # pauses
print(app.invoke(lg.Command(resume="ok"), config))  # {'answer': 'ok'}
```

The parent needs the checkpointer; the child inherits the saver at compile time. The child's own
checkpoint lives under a namespace, so the resume finds the paused child task again. Details on
[Subgraphs](subgraphs.md).

## In the Rust API

The Rust node calls the free function and propagates its `Err` with `?`; the run reports the pause as
`Error::Interrupt`, and `resume` answers it.

```rust
// excerpt: examples/interrupt/native_demo.rs
.add_node("review", |state: &ReviewState| {
    // First run: unwinds with an interrupt. After `resume`, the same call returns
    // the JSON value supplied there.
    let answer = interrupt(json!({
        "question": format!("Approve `{}`?", state.draft),
        "options": ["approve", "reject"],
    }))?;
    let approved = answer
        .get("approved")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(NodeOutput::new().set("approved", approved))
})
```

The caller recognises the pause by inspecting the error rather than a returned key:

```rust
// excerpt: examples/interrupt/native_demo.rs
let paused = match graph.invoke(&ReviewState::default(), &config) {
    Err(error) if error.is_interrupt() => error.interrupt().expect("checked").clone(),
    Err(error) => panic!("unexpected error: {error}"),
    Ok(_state) => panic!("expected a pause"),
};
let paused_at = graph
    .get_state(thread)
    .expect("state reads")
    .expect("a paused thread has a checkpoint")
    .next;
let answer: Value = serde_json::from_str(ANSWER).expect("answer parses");
let final_state = graph.resume(thread, answer).expect("resume runs");
```

`paused` is the `Interrupt` with the payload and the node name, and `paused_at` is the list of nodes the
resume would run. `graph.get_state(thread)` returns `Option<StateSnapshot>`; its `next` field names the
paused node, as on the Python side. `resume_in(thread, namespace, value)` resumes a paused child graph
directly.

## Choosing a pause mechanism

| Need | Mechanism | Choose when |
|---|---|---|
| Ask a human a question mid-run | `interrupt(value)` | The pause belongs to a node and carries a payload |
| Stop before or after a named node | `interrupt_before` / `interrupt_after` | The breakpoint is a debugging or inspection point |
| Pause, edit the state, then continue | `Command(update=…, resume=…)` | An approval includes a correction |
| Pause without a checkpointer | Not supported | Compile with a saver and use a thread |
| Stop a run for good | Cooperative stop | The work is being cancelled, not continued |

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| The resume raises `RuntimeError` | No checkpointer was compiled | Compile with a saver and pass a thread |
| A side effect happened twice | The node re-runs from the top | Move it into an earlier node or make it idempotent |
| The second question is answered with the first answer | Two interrupts were resumed out of order | Resume once per pause, in order |
| `snapshot.interrupts` is empty at a breakpoint | `interrupt_before` produces a static pause | Read `snapshot.next` instead |
| A resume with `None` does nothing | The thread is paused on `interrupt()`, not a breakpoint | Send `Command(resume=…)` |
| The answer is ignored | The resume value went into the state, not the interrupt | Return it through `interrupt()` |
| A subgraph interrupt never reaches the caller | The parent was compiled without a checkpointer | Give the parent a saver |

## Next steps

- [Subgraphs](subgraphs.md) — Use a compiled graph as a node, with its own namespace
- [Parallelism](parallelism.md) — Supersteps, fan-out, joins and `Send`
- [Fault tolerance](fault-tolerance.md) — Retries, timeouts and error handlers for nodes that fail
