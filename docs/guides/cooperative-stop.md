# Cooperative stop

<p class="subtitle">Stop a run at a super-step boundary and keep what completed.</p>

A node runs to completion: the blocking engine has no way to interrupt a closure that is already running.
Stopping is therefore **cooperative**. The engine reads a control handle between super-steps, finishes the
step it has started, and returns a partial result whose `next` field names the work that never began.

## Where a stop is observed

The control handle is read once per super-step, at the moment the engine is about to schedule the next
one. That single check is the whole mechanism.

<figure class="dg">
--8<-- "snippets/diagrams/stop-boundary.svg"
<figcaption><strong>Figure 1.</strong> A stop request is seen between super-steps: the running step finishes, its writes merge, the checkpoint is written, and the run returns with <code>next</code> pointing at the unstarted work.</figcaption>
</figure>

Reading the diagram left to right: a step that is already running is never disturbed, and the request is
looked at on the following turn of the loop. The answer is not a failed node — nothing retries it, no
`error_handler` sees it — but a distinct error that the caller can tell apart from a real failure. Because
the checkpoint is written before the run returns, the thread is left in a describable state: `values` holds
everything that completed, and `next` holds the tasks that were skipped.

## Draining and aborting

Two requests share the boundary check. A **drain** keeps the super-step that has finished; an **abort**
throws the in-flight super-step away.

<figure class="dg">
--8<-- "snippets/diagrams/stop-drain-vs-abort.svg"
<figcaption><strong>Figure 2.</strong> The two ways to stop and what each leaves behind: a drain commits the finished step and reports <code>Error::Drained</code>, an abort discards the step that was running.</figcaption>
</figure>

The distinction is visible in the error text. A drain fails the run with `Graph drained: <reason>`, which
maps to `GraphDrained` in Python and carries the reason on the exception. An abort fails it with
`run aborted by RunControl` when the flag is seen at a boundary, and with `the run was aborted; the current
superstep was discarded` when it is seen after a step has completed — the second form is the engine
declining to write that step's checkpoint.

In Rust the same handle exposes both: `RunControl::request_drain(reason)` and `RunControl::abort()`.
`request_drain` records the first reason it is given and also sets the abort flag, and the reason is what
tells the engine to keep the finished step rather than discard it.

## Requesting a drain

A drain can be requested from any thread, which is what makes it usable from a signal handler, a shutdown
hook or an HTTP endpoint.

```python
import threading

import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained

started = threading.Event()

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: (started.set(), {"value": 1})[1])
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stop"}}
control = lg.RunControl()


def run():
    try:
        app.invoke({"value": 0}, config, control=control)
    except GraphDrained as exc:
        print("drained:", exc.reason)          # drained: user stop


thread = threading.Thread(target=run)
thread.start()
started.wait()                                 # node "a" is running
control.request_drain("user stop")
thread.join()

snapshot = app.get_state(config)
print(snapshot.values)                         # {'value': 1}
print(snapshot.next)                           # ('b',)
print(app.invoke(None, config))                # {'value': 2}
```

The event makes the test deterministic: the request is sent while `a` runs, and the boundary after `a` is
the point where the engine sees it. `a`'s write is committed, `b` never runs, and the thread continues from
`next` with a plain `invoke(None, config)`.

The Rust handle behaves the same way. `RunConfig::with_control` attaches it to one run.

```rust
// Compiled and run against this crate; prints "Graph drained: user stop".
use std::thread;
use std::time::Duration;

use langgraph_rs::{NodeOutput, RunConfig, RunControl, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Counter {
    value: i64,
}

impl langgraph_rs::State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let graph = StateGraph::<Counter>::new()
        .add_node("slow", |_state: &Counter| {
            thread::sleep(Duration::from_millis(50));
            Ok(NodeOutput::new().set("value", 1))
        })
        .add_node("report", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("slow")
        .add_edge("slow", "report")
        .add_edge("report", langgraph_rs::END)
        .compile()?;

    let control = RunControl::new();
    let handle = {
        let control = control.clone();
        thread::spawn(move || {
            let config = RunConfig::new().with_control(control);
            graph.invoke(&Counter::default(), &config)
        })
    };
    thread::sleep(Duration::from_millis(10));
    control.request_drain("user stop");
    let _ = handle.join().expect("the run thread finishes");
    Ok(())
}
```

`RunControl` is a handle over shared flags, so the clone and the original observe the same state. In an
async graph `wait_aborted()` waits for the flag instead of sleeping.

## Stopping from inside a node

A node can ask for the stop itself, which is how a long loop decides that it has done enough for one run.
The request travels through the runtime the node is executing in.

```python
import langgraph_rs as lg
from langgraph_rs.errors import GraphDrained
from langgraph_rs.runtime import get_runtime


def node(state):
    get_runtime().control.request_drain("shutdown")
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", node)
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "node-stop"}}

try:
    app.invoke({"value": 0}, config)
except GraphDrained as exc:
    print("drained:", exc.reason)      # drained: shutdown

print(app.get_state(config).values)    # {'value': 1}
print(app.get_state(config).next)      # ('b',)
```

The node's own write is inside the step that completes, so it survives. Asking for the stop does not
truncate the node: the return value is merged like any other write.

## Abandoning a stream

Closing a stream is a drain request as well. A generator that is closed early cannot keep the run alive in
the background, so the engine stops at the next boundary.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "stream-stop"}}

stream = app.stream({"value": 0}, config)
print(next(iter(stream)))         # the chunk produced by node "a"
stream.close()

snapshot = app.get_state(config)
print(snapshot.values)            # {'value': 1}
print(snapshot.next)              # ('b',)
```

A `break` out of a loop over the stream has the same effect once the generator is closed.

## What is kept

| Situation | `values` | `next` | Error |
|---|---|---|---|
| Drain before the first super-step | empty: no step has run | `('__start__',)` | `GraphDrained` |
| Drain between super-steps | everything committed so far | the tasks that never started | `GraphDrained` |
| Drain requested inside a node | the state including that node's writes | the node that followed it | `GraphDrained` |
| Abort while a super-step runs | the state before that step | the tasks of the discarded step | `RuntimeError` |
| Abort at a boundary | everything committed so far | the tasks that never started | `RuntimeError` |

Without a checkpointer there is nothing to keep: the error carries the reason and nothing else, and no
thread exists to resume. Attach a saver before relying on a stop.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Expecting a node to stop mid-execution | The node runs to its return value | Check the control flag inside the node, or split the work into steps |
| Treating `GraphDrained` as a failure | A retry replays the whole run | Catch it, then resume from the thread |
| Reusing a drained `RunControl` | The next run stops before its first step | Create one handle per run |
| Calling `abort()` for a graceful shutdown | The in-flight super-step is discarded | Call `request_drain(reason)` |
| Stopping without a saver | The partial state is not addressable afterwards | Compile with a checkpointer |
| Assuming the reason reaches every observer | The first reason wins; later requests keep it | Record the reason at the call site |

## Next steps

- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
- [Run a local server](local-server.md) — Exposing a compiled graph over HTTP without a built-in server
