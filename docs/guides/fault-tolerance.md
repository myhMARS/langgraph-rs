# Fault tolerance

<p class="subtitle">Retries, timeouts and error handlers for nodes that fail.</p>

A node can fail, hang, or take the process down with it. Three mechanisms cover those cases: **retries**
for transient errors, **timeouts** for an attempt that never returns, and an **error handler** for a
failure that needs a fallback. All three are configured per node, and a run that fails keeps whatever the
checkpointer has already committed.

## The failure path

A node attempt ends either with writes or with an error. From an error there are three exits: a retry, the
node's handler, or the end of the run.

<figure class="dg">
--8<-- "snippets/diagrams/fault-failure-path.svg"
<figcaption><strong>Figure 1.</strong> One node attempt and the three exits from a failure: a retry while the policy allows it, the node's handler, or the end of the run; an interrupt bypasses the path.</figcaption>
</figure>

Reading the diagram left to right: the attempt returns either writes or an error, and only two facts
decide what happens next — whether the retry policy matches the error message and whether an attempt is
left. When the budget is spent, the node's `error_handler` runs in the next super-step, and without a
handler the run aborts with `Error::Node`. An `interrupt()` is not part of this path: it raises a distinct
error that the engine turns into a pause, so no policy ever retries it.

## Retry policies

A retry policy bounds how often one node attempt is repeated and how long the engine waits between
attempts. It is opt-in per node, and the default policy retries nothing.

In Rust the policy is a value built from a small set of fields:

| Field | Meaning |
|---|---|
| `max_attempts` | Total attempts, including the first one |
| `initial_backoff` | Wait before the second attempt |
| `multiplier` | Growth applied after every failed attempt |
| `max_backoff` | Upper bound for a single wait |
| `jitter` | Fraction removed from a wait, deterministically |
| `retry_on` | Substrings of the error message that are retried; empty means the LangGraph default set |
| `condition` | Callable form of `retry_on`; set by adapters, not by the builder |

`RetryPolicy::new(3)` tries three times without sleeping. `should_retry` with no predicates reproduces
LangGraph's `default_retry_on`: connection problems are retried, ordinary programming errors are not.

```rust
// Compiles and runs as a standalone program against this crate; prints 3.
// The graph shape mirrors examples/app_structure/docs_snippet.rs.
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use langgraph_rs::{NodeOutput, RetryPolicy, RunConfig, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Job {
    attempts: i64,
}

impl langgraph_rs::State for Job {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("attempts")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let policy = RetryPolicy::new(3)
        .with_backoff(Duration::from_millis(10))
        .with_multiplier(2.0)
        .with_max_backoff(Duration::from_millis(100))
        .with_retry_on(["temporary"]);

    let seen = Arc::new(AtomicU32::new(0));
    let graph = StateGraph::<Job>::new()
        .add_node_with_retry("flaky", policy, {
            let seen = seen.clone();
            move |_state: &Job| {
                let attempt = seen.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt < 3 {
                    Err(langgraph_rs::Error::other("temporary failure"))
                } else {
                    Ok(NodeOutput::new().set("attempts", attempt as i64))
                }
            }
        })
        .set_entry_point("flaky")
        .add_edge("flaky", langgraph_rs::END)
        .compile()?;

    let output = graph.invoke(&Job::default(), &RunConfig::new())?;
    assert_eq!(output.attempts, 3);
    Ok(())
}
```

The closure fails twice with a message that contains `temporary`, the predicate matches, and the third
attempt returns. `add_node_with_retry` attaches the policy at registration; `set_retry(node, policy)` does
the same for a node that is already registered.

The Python binding uses LangGraph's field names and defaults: `initial_interval` 0.5 s, `backoff_factor`
2.0, `max_interval` 128 s, `jitter` on. `retry_on` takes exception classes instead of substrings.

```python
import langgraph_rs as lg

calls = {"n": 0}


def flaky(state):
    calls["n"] += 1
    if calls["n"] < 3:
        raise RuntimeError("boom")
    return {"n": calls["n"]}


graph = lg.StateGraph({"n": "last_value"})
graph.add_node(
    "flaky",
    flaky,
    retry_policy=lg.RetryPolicy(
        max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)
    ),
)
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}))      # {'n': 3}
```

Leaving `retry_on` out does not disable retries; it selects the LangGraph default set. The next block
shows the difference: a connection error is retried, a programming error is not.

```python
import langgraph_rs as lg


def build(exc_type):
    calls = {"n": 0}

    def node(state):
        calls["n"] += 1
        if calls["n"] < 3:
            raise exc_type("boom")
        return {"n": calls["n"]}

    graph = lg.StateGraph({"n": "last_value"})
    graph.add_node("f", node, retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001))
    graph.add_edge(lg.START, "f")
    graph.add_edge("f", lg.END)
    return graph


print(build(ConnectionError).compile().invoke({"n": 0}))   # {'n': 3}
try:
    build(RuntimeError).compile().invoke({"n": 0})
except RuntimeError:
    print("not retried, raised after the first attempt")
```

!!! warning "A retried node must be idempotent"
    The side effects of a failed attempt are not rolled back. A node that charges a card, sends a mail or
    appends to a log repeats that work on every attempt.

## Timeouts

A timeout bounds one attempt of a node. Two clocks are involved: `run_timeout` for the whole attempt and
`idle_timeout` for the time since the node last reported progress.

<figure class="dg">
--8<-- "snippets/diagrams/fault-timeout-paths.svg"
<figcaption><strong>Figure 2.</strong> Which engine enforces which clock: the blocking Rust engine enforces <code>run_timeout</code> only, the async engine enforces both, and the Python binding rejects a timeout on a sync node.</figcaption>
</figure>

| Engine | `run_timeout` | `idle_timeout` |
|---|---|---|
| Rust, blocking graph | Enforced: the attempt runs on a helper thread, and expiry fails the run with `Error::Timeout` | Stored, not enforced |
| Rust, async graph | Enforced by `tokio::time::timeout` | Enforced by a progress-aware wrapper, failing with `Error::IdleTimeout` |
| Python, `async def` node | Enforced, raising `NodeTimeoutError` | Accepted; the async engine enforces it |
| Python, plain function | Rejected by `compile()` with `ValueError` | Rejected the same way |

The blocking engine cannot cancel a Rust closure, so it runs the attempt on a helper thread and stops
waiting when the deadline passes. The closure keeps running to completion and its late result is discarded. A
timed-out attempt is therefore indistinguishable from a failed one: the retry policy or a handler treats it
like any other error.

```python
import asyncio

import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError


async def slow(state):
    await asyncio.sleep(0.2)
    return {"value": 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as exc:
    print(exc)      # Node 'slow' exceeded its run timeout of 0.050s (elapsed: 0.050s).
```

A sync Python node has no cancellation point, so the binding refuses the policy instead of abandoning
work silently. The failure arrives at `compile()`, before the graph runs.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", lambda state: {"value": 1}, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    graph.compile()
except ValueError as exc:
    print(exc)      # Node timeouts are only supported for async nodes ...
```

`timeout=0.05` is shorthand for `TimeoutPolicy(run_timeout=0.05)`; the policy form also accepts
`idle_timeout`. In Rust, `add_node_with_timeout` and `set_timeout` attach the policy, and
`Send::with_timeout` overrides it for one dynamically created task.

## Error handlers

An error handler is a node that runs in place of a failed one, in the next super-step, and whose writes
replace the failed node's writes.

In Rust the edge is declared on the builder and the handler reads the failure from `last_error()`:

```rust
// Compiles and runs as a standalone program against this crate; prints "handled: nope".
// The graph shape mirrors examples/app_structure/docs_snippet.rs.
use langgraph_rs::{last_error, NodeOutput, RunConfig, StateGraph, StateSchema};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Status {
    status: String,
}

impl langgraph_rs::State for Status {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("status")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let graph = StateGraph::<Status>::new()
        .add_node("boom", |_state: &Status| {
            Err(langgraph_rs::Error::other("nope"))
        })
        .add_node("recover", |_state: &Status| {
            let failure = last_error();
            let message = failure.map(|failure| failure.message).unwrap_or_default();
            Ok(NodeOutput::new().set("status", format!("handled: {message}")))
        })
        .set_entry_point("boom")
        .add_error_edge("boom", "recover")
        .add_edge("recover", langgraph_rs::END)
        .compile()?;

    let output = graph.invoke(&Status::default(), &RunConfig::new())?;
    assert_eq!(output.status, "handled: nope");
    Ok(())
}
```

`last_error()` returns a `NodeFailure { node, message, attempts }`; its `Display` form is
``node `boom` failed after 1 attempt(s): nope``. Outside a handler the call returns `None`.

The Python binding takes the handler directly on the node. A callable is registered as a hidden
`__error_handler__<node>` node, and a string names an existing node.

```python
import langgraph_rs as lg


def boom(state):
    raise RuntimeError("nope")


def recover(state):
    return {"status": "handled"}


graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=recover)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))      # {'status': 'handled'}
```

Two limits are worth stating plainly. The Python binding does not expose `last_error()`, so a Python
handler cannot read the failure's message; and `add_error_edge` exists only in Rust, where `error_handler`
is a node name. A handler that raises ends the run with the handler's own error.

## What a failure leaves behind

| Where the failure happens | What the caller sees | What the thread keeps |
|---|---|---|
| Retried and then succeeds | The final state | Every committed super-step; `RunReport` holds the attempt count (Rust) |
| Retried and gives up, handler present | The state after the handler's writes | The handler's super-step |
| Retried and gives up, no handler | The node's own exception in Python; `Error::Node` in Rust | The previous checkpoint, with the failing task recorded in `tasks` |
| Timeout | `NodeTimeoutError` in Python; `Error::Timeout` in Rust | The previous checkpoint |
| `interrupt()` | The interrupt payload, never an exception from `invoke` in Python | The paused checkpoint |

With a checkpointer, the failure is recorded on the checkpoint that was current when the super-step
started: `get_state` reports the task with its node name and its error after the exception has been
handled. That is what makes a failed run debuggable without a log.

## Durability and crashes

`durability` decides how much of a run survives a process crash. The default is `async`, which queues
each checkpoint to a background writer and flushes it when the run ends; `sync` writes every super-step
before the run continues; `exit` persists only the initial, interrupt and final checkpoints. In Python
the setting travels in the run config as `{"durability": "sync"}`.

The background writer is only started for a saver that can block. An in-memory saver cannot, so
`async` and `sync` behave identically with `InMemorySaver` and a crash loses the thread either way. For a
durable thread, pair `sqlite`, `redis` or `postgres` with `durability="sync"`.

## Choosing a mechanism

| Symptom | Mechanism | Choose when |
|---|---|---|
| A network call fails intermittently | Retry policy with a matching predicate | The operation is safe to repeat |
| A model call occasionally returns a rate-limit error | Retry policy with exponential backoff | The provider documents a retry window |
| A node blocks forever | `run_timeout` | The engine can stop waiting for the attempt |
| A streaming node stalls mid-answer | `idle_timeout` | The graph is async, or built in Rust |
| A failure needs a fallback answer | Error handler | The run should continue with substitute writes |
| A failure must reach the caller | No handler | The run cannot produce a usable result |
| Work must stop at a known point | `interrupt()` | A human or a service decides what happens next |

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Retrying a node with side effects | The effect is applied once per attempt | Move the effect out, or make it idempotent |
| `retry_on` that never matches | The first failure aborts the run | Match the message substring (Rust) or the exception class (Python) |
| `idle_timeout` on a blocking Rust graph | The deadline is stored and never enforced | Use `run_timeout`, or an async graph |
| A timeout on a sync Python node | `ValueError` at `compile()` | Make the node `async def` |
| A handler that raises | The run ends with the handler's error | Handle inside the handler, or let the run abort by design |
| Raising an exception to pause | The run fails instead of pausing | Call `interrupt()` |

## Next steps

- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Application structure](application-structure.md) — How to lay out a project that hosts a graph
- [Test](testing.md) — Testing nodes, graphs, checkpoints, interrupts and failures
