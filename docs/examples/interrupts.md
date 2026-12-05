# Pause for human input

<p class="subtitle">Pause a run, then resume it with an answer.</p>

An interrupt suspends a run in the middle of a node and hands a payload to the caller. The pause is
durable: the thread keeps its checkpoint, the pending node is recorded, and the process that resumes
does not have to be the process that paused. Resuming re-runs the node from the top, with
`interrupt()` returning the answer instead of raising.

## The problem

A review step needs an answer that does not exist yet — approve or reject a draft. The program drafts a
document, pauses before the decision, returns the question to the caller, and finishes once the answer
arrives.

<figure class="dg">
--8<-- "snippets/diagrams/ex-interrupt-pause.svg"
<figcaption><strong>Figure 1.</strong> The first <code>invoke</code> runs <code>draft</code>, pauses inside <code>review</code> and returns the interrupt payload; the second one carries the answer, re-runs <code>review</code> and lets <code>publish</code> finish the thread.</figcaption>
</figure>

A pause is not an error and not a failure of the run: committed writes stay, the checkpoint is written,
and `snapshot.next` names the node that would have run. The caller decides when to continue, and with
what value.

## The program

```python
import langgraph_rs as lg


def review(state):
    answer = lg.interrupt({"question": f"Approve {state['draft']}?"})
    return {"approved": bool(answer["approved"])}


def publish(state):
    label = "published" if state["approved"] else "rejected"
    return {"draft": f"{state['draft']} [{label}]"}


graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
graph.add_node("draft", lambda state: {"draft": "Quarterly report v1"})
graph.add_node("review", review)
graph.add_node("publish", publish)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", "review")
graph.add_edge("review", "publish")
graph.add_edge("publish", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "review-1"}}

paused = app.invoke({"draft": "", "approved": False}, config)
print(paused["__interrupt__"][0].value)
print(app.get_state(config)["next"])

print(app.invoke(lg.Command(resume={"approved": True}), config))
```

```text
{'question': 'Approve Quarterly report v1?'}
('review',)
{'approved': True, 'draft': 'Quarterly report v1 [published]'}
```

The paused result carries `__interrupt__`, a list with one entry per paused task; `.value` is the
payload that `interrupt()` was called with. The snapshot's `next` is `('review',)`, the node that will
re-run. `Command(resume=…)` supplies the value that `interrupt()` returns on the second pass, so
`review` completes normally and writes `approved`.

## The node runs twice

The replay is the part that changes how a node is written.

<figure class="dg">
--8<-- "snippets/diagrams/ex-interrupt-replay.svg"
<figcaption><strong>Figure 2.</strong> The node body runs once before the pause and again after the resume, so anything before <code>interrupt()</code> — a write, an HTTP call, a counter — happens twice.</figcaption>
</figure>

```python
import langgraph_rs as lg

seen = []


def review(state):
    seen.append(state["draft"])
    answer = lg.interrupt({"question": "approve"})
    return {"approved": bool(answer.get("approved"))}


graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
graph.add_node("draft", lambda state: {"draft": "v1"})
graph.add_node("review", review)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", "review")
graph.add_edge("review", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
thread = "twice"
app.invoke({"draft": "", "approved": False}, thread_id=thread)
print("after pause:", len(seen))
app.invoke(lg.Command(resume={"approved": True}), thread_id=thread)
print("after resume:", len(seen))
```

```text
after pause: 1
after resume: 2
```

Anything with a side effect therefore belongs after the resume value arrives, or behind a guard that
makes the second pass a no-op.

## Pausing at compile time

`interrupt_before` and `interrupt_after` pause a graph at fixed points without changing any node. A
fixed pause is not reported in `snapshot.interrupts`; it shows up as `next` pointing at the node that
has not run, and it continues with `continue_thread`.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), interrupt_before=["b"])
thread = "static"
print(app.invoke({"value": 0}, thread_id=thread))
snapshot = app.get_state(thread)
print(snapshot["next"], snapshot["interrupts"])
print(app.continue_thread(thread))
```

```text
{'value': 1}
('b',) ()
{'value': 2}
```

## The same graph in Rust

The native API reports the pause as `Err(Error::Interrupt)` rather than as a value in the result, and
resumes with `graph.resume(thread, value)`.

```rust
// examples/interrupt/native_demo.rs — the same review graph against the native API.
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

```rust
// examples/interrupt/native_demo.rs — detecting the pause and resuming the thread.
let paused = match graph.invoke(&ReviewState::default(), &config) {
    Ok(state) => state,
    Err(error) if error.is_interrupt() => error.interrupt().expect("checked").clone(),
    Err(error) => panic!("unexpected error: {error}"),
};
let snapshot = graph
    .get_state(thread)
    .expect("state reads")
    .expect("a paused thread has a checkpoint");
let paused_at = snapshot.next.first().cloned().unwrap_or_default();
let final_state = graph.resume(thread, answer).expect("resume runs");
```

`error.interrupt()` returns the `Interrupt` structure with the node name and the payload;
`error.is_interrupt()` is the test that separates a pause from a real failure.

## Why it works

1. `review` calls `interrupt(payload)`, which unwinds the node with `Error::Interrupt` and writes a
   checkpoint that records the payload and the pending node.
2. `invoke` returns with `__interrupt__` populated, and `get_state` reports `next = ('review',)`.
3. `Command(resume=answer)` starts the thread again from that checkpoint; `review` runs from its first
   line, and this time `interrupt()` returns `answer` instead of raising.
4. The node returns its writes, `publish` runs in the next super-step, and the run ends.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A side effect before `interrupt()` | It runs twice: once before the pause, once after the resume | Move it after the resume value, or guard it |
| Calling `interrupt()` outside a node | `RuntimeError: interrupt() can only be called from inside a running graph node` | Call it only from node code |
| No checkpointer | There is no thread to pause, and the run cannot resume | Compile with a saver |
| Expecting the static pause in `snapshot.interrupts` | Fixed pauses are reported through `next`, not through that list | Read `next`, continue with `continue_thread` |
| A resume value the node cannot parse | The node fails on the second pass, after the checkpoint was written | Validate the payload, or keep it a plain object |

## Next steps

- [Stream a run](streaming.md) — The same run seen as values, updates and custom chunks
- [Async nodes](async-nodes.md) — Awaiting nodes and concurrent super-steps
- [Stop a run early](cooperative-stop.md) — Stop at a super-step boundary and keep the completed work
