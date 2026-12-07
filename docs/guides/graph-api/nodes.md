# Configure nodes

<p class="subtitle">Runtime context, retries, timeouts, error handlers and caching.</p>

A node is a function, and registering it also declares the policy around that function: how many times a
failure is retried, how long one attempt may run, what happens after the last failure, and whether a
result may be reused. All of it is declared where the node is registered, so the graph is the single
place that describes operational behaviour.

## What a node call goes through

Every scheduled task passes through the same pipeline before its writes are merged, and each stage can
end the call early.

<figure class="dg">
--8<-- "snippets/diagrams/nodes-failure-path.svg"
<figcaption><strong>Figure 1.</strong> One node attempt: a cache hit short-circuits the call, a raised error goes to the retry decision, a retry re-enters the attempt, and a permanent failure goes to the handler or aborts the run.</figcaption>
</figure>

The diagram reads as a decision chain. The cache is consulted first, because a hit needs neither the node
nor its retry budget. A miss runs the node once; an error, a timeout included, becomes a failure record and
the retry policy decides whether another attempt is allowed. When the policy refuses, the error edge — if
the node has one — hands control to the handler node in the next super-step; without one the run aborts and
the failure reaches the caller.

Two properties follow from the order. The cache sits outside the retry loop, so a cached result is never
retried, and the handler sits outside the whole loop, so it sees the final failure rather than an
intermediate attempt.

## The node contract

A node takes a read-only view of the state and returns the writes it wants applied. It never mutates the
state, never returns the whole state, and never decides when it runs.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "trace": "append"})
graph.add_node("first", lambda state: {"value": state["value"] + 1, "trace": ["first"]})
graph.add_node("noop", lambda state: {})
graph.add_node("last", lambda state: {"trace": ["last"]})
graph.add_edge(lg.START, "first")
graph.add_edge("first", "noop")
graph.add_edge("noop", "last")
graph.add_edge("last", lg.END)

print(graph.compile().invoke({"value": 0, "trace": []}))
```

Returning an empty mapping is the idiomatic no-op: the node ran, and it wrote nothing. The return value is
a mapping of channel to value, and every key goes through that channel's reducer, so a node cannot tell
whether its write replaces or appends; that is the channel's decision.

In Rust the same contract is `Fn(&S) -> Result<NodeOutput>`, and the writes are built with
`NodeOutput::new().set("value", ...)`. `set` takes anything serializable and panics if serialization
fails; `try_set` returns the error instead, which is the right choice for library code.

### Generator nodes

A generator function is accepted as a node. Its yields are folded the way LangGraph folds them: a yield
is added to the running value with `+` when it supports addition, and replaces it otherwise. A mapping
does not add to a mapping, so **the last mapping a node yields is the node's output** — a `return` value
after the yields is ignored.

```python
import langgraph_rs as lg


def draft(state):
    yield {"trace": ["drafting"]}
    yield {"value": state["value"] + 1, "trace": ["drafted"]}


graph = lg.StateGraph({"value": "last_value", "trace": "append"})
graph.add_node("draft", draft)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", lg.END)

print(graph.compile().invoke({"value": 0, "trace": []}))
# {'trace': ['drafted'], 'value': 1}
```

The intermediate yields do not reach the state; they are streamed as the node runs and the engine keeps
only the folded result, exactly as LangGraph does. `async def node(...): yield ...` works too, under
`ainvoke` or `astream`. For progress that is not state, `get_stream_writer()` is the direct route.

## Runtime context and `RunConfig`

A node that needs something other than the state takes a second parameter, the runtime context of the
call.

```python
import langgraph_rs as lg


def node(state, runtime):
    runtime.heartbeat()                       # refresh the node's timeout clock
    return {"value": state.get("value", 0) + 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("node", node)
graph.add_edge(lg.START, "node")
graph.add_edge("node", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

The context carries the store, the cooperative-stop control, the namespace of the current graph, the
caller-supplied context value and the execution info the tracing layer fills in. It exists so a node does
not need a global to reach those services.

In Rust the same information arrives through `RunConfig` and the run-scoped helpers:

| Need | Python | Rust |
|---|---|---|
| Caller context | `runtime.context` | `RunConfig::with_context(value)`, `current_context()` |
| Long-term memory | `runtime.store` | `RunConfig::with_store(...)`, `get_store()` |
| Cooperative stop | `runtime.control` | `RunConfig::with_control(...)`, `RunControl::request_drain` |
| Keepalive | `runtime.heartbeat()` | `RunControl` plus the async executor's idle watchdog |
| Thread and step | `runtime.namespace` | `get_config()`, `CompiledGraph::get_state(thread)` |

`RunConfig` also carries `thread_id`, `checkpoint_ns`, `recursion_limit`, `max_concurrency`, `durability`,
`tags`, `metadata` and `configurable`, and it is per run: a value set there applies to one invocation and
does not change the compiled graph.

## Retries and backoff

A retry policy decides how many attempts a node gets and how long the engine waits between them.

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
        max_attempts=3,
        initial_interval=0.001,
        retry_on=(RuntimeError,),
    ),
)
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}), calls)      # {'n': 3} {'n': 3}
```

`max_attempts` counts the first execution, so three means one call plus two retries. The parameters are the
same in both languages: an initial interval, a multiplier, a cap, and a jitter fraction that shortens a
backoff deterministically rather than randomly.

| Parameter | Python | Rust | Meaning |
|---|---|---|---|
| Attempts | `max_attempts` | `max_attempts` | Total attempts, first one included |
| First wait | `initial_interval` | `initial_backoff` | Sleep before the second attempt |
| Growth | `backoff_factor` | `multiplier` | Factor applied after each failure |
| Cap | `max_interval` | `max_backoff` | Upper bound on the wait |
| Jitter | `jitter` | `jitter` | Fraction of the wait that may be removed |
| Predicate | `retry_on` | `retry_on` / `condition` | Which failures are retryable |

The predicate is where policies usually go wrong. With no predicate, both libraries apply LangGraph's
`default_retry_on`: an error whose message mentions a connection problem is retried, and the usual
programming errors (`RuntimeError`, `ValueError`, `TypeError`, …) are not.

```python
import langgraph_rs as lg

attempts = {"n": 0}


def network(state):
    attempts["n"] += 1
    raise RuntimeError("ConnectionError: reset by peer")


graph = lg.StateGraph({"n": "last_value"})
graph.add_node("network", network, retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001))
graph.add_edge(lg.START, "network")
graph.add_edge("network", lg.END)

try:
    graph.compile().invoke({"n": 0})
except RuntimeError:
    print("attempts:", attempts["n"])       # 3: a connection error is retryable by default
```

In Rust the predicate list is a set of substrings matched against the error message, and the callable form
is the `condition` field: `policy.condition = Some(Arc::new(|message| message.contains("429")))`. There is
no builder method for it, so a pure-Rust caller assigns the field directly.

## Timeouts

A timeout bounds one attempt. `run_timeout` is enforced; `idle_timeout` is accepted and stored but the
blocking engine does not enforce it, because it cannot observe progress while a node call is in flight.

!!! warning "Sync nodes cannot time out in Python"
    A Python function that blocks holds a thread the interpreter cannot cancel, so the Python binding
    rejects a timeout on a sync node at `compile()` time with
    `Node timeouts are only supported for async nodes because sync Python execution cannot be safely
    cancelled in-process.` The Rust engine does enforce `run_timeout` for a blocking node by running the
    attempt on a helper thread and abandoning it when the deadline passes.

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
except NodeTimeoutError as error:
    print(type(error).__name__, "->", str(error).splitlines()[0])
```

The same rule seen from the other side — a sync node with a timeout fails at compile time, before anything
runs:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", lambda state: {"value": 1}, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    graph.compile()
except ValueError as error:
    print(str(error))       # Node timeouts are only supported for async nodes …
```

`timeout` accepts a number of seconds, a `timedelta` or a `TimeoutPolicy(run_timeout=..., idle_timeout=...)`.
In Rust the policy is `TimeoutPolicy::new().with_run_timeout(duration)`, attached with
`add_node_with_timeout` or `set_timeout`, and `Send::with_timeout` overrides it for a single task.

## Error handlers

An error handler is a node that runs after another node failed permanently, so a recoverable failure does
not abort the run.

```python
import langgraph_rs as lg


def boom(state):
    raise RuntimeError("upstream unavailable")


def handle(state):
    return {"status": "degraded"}


graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=handle)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))     # {'status': 'degraded'}
```

The handler receives the state as it stood after the last successful super-step, and its return value is
what the graph keeps; the failed node's partial writes are not applied. The handler runs in the next
super-step, so it is a normal node with its own retries, timeout and cache policy.

Rust exposes the same idea in two forms. `add_error_edge(from, handler)` routes permanent failures of a
node to a handler node, and a handler can read the structured failure with `last_error()`, which returns a
`NodeFailure { node, message, attempts }` displayed as ``node `x` failed after 3 attempt(s): …``. The
Python binding has the per-node `error_handler=` argument but no `last_error()` equivalent, so a Python
handler sees the state only.

## Caching

A cache policy reuses a node's output for an identical input instead of running the node again.

```python
import langgraph_rs as lg

runs = {"n": 0}


def expensive(state):
    runs["n"] += 1
    return {"n": state["n"] + 1}


graph = lg.StateGraph({"n": "last_value"})
graph.add_node("expensive", expensive, cache_policy=lg.CachePolicy(ttl=60))
graph.add_edge(lg.START, "expensive")
graph.add_edge("expensive", lg.END)

app = graph.compile(cache=lg.InMemoryCache())
print(app.invoke({"n": 0}), runs["n"])      # {'n': 1} 1
print(app.invoke({"n": 0}), runs["n"])      # {'n': 1} 1 — the second call was cached
```

The default key is the node name plus the serialized node input, so two runs with the same input collide on
purpose. A policy can set a lifetime and a custom key function when that is too coarse. Interrupts and
failures are never cached: a node that paused or raised is a node whose output does not exist.

In Rust the wiring is `with_cache(Arc<dyn NodeCache>)` on the builder plus `set_cache(node, policy)`; the
backends are `InMemoryCache`, `SqliteCache`, `RedisCache` and `PostgresCache`.

## Metadata and destinations

Metadata is free-form data attached to a node for tooling, and a destination list is a static allow-list of
where a node may jump.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("cleanup", lambda state: {"value": 1}, metadata={"owner": "ops", "tier": "housekeeping"})
graph.add_edge(lg.START, "cleanup")
graph.add_edge("cleanup", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

Metadata does not change execution: it is stored on the node and read back through
`node_metadata_for(node)` in Rust. Destinations are enforced — `add_node_with_destinations(name,
destinations, node)` or `set_destinations(name, destinations)` narrows what a node may route to, which
turns a mistyped `goto` into a compile-time failure instead of a run that walks into an unrelated branch.

Two further knobs are Rust-only. `add_node_deferred` (or `set_deferred(name)`) marks a node that runs only
after every regular task of the super-step finished, which is how a summariser is kept off the critical
path. `add_node_with_input_schema(name, schema, node)` stores a JSON schema describing what the node
expects, without changing what it receives.

## Which option for which failure

| Symptom | Option | Scope |
|---|---|---|
| A transient network or rate-limit error | Retry policy with a predicate | Per node, per attempt |
| One attempt runs too long | `run_timeout` | Per node or per `Send` |
| A known failure the graph can absorb | Error handler or error edge | Per node |
| A node keeps failing and the run must stop | Nothing — the default | Per run |
| The same input is recomputed on every run | Cache policy plus a cache backend | Per node |
| A node may only reach certain nodes | Destination allow-list | Per node |
| A node must run after everything else | `add_node_deferred` | Per node |
| A value that is not state | Context on `RunConfig` | Per run |

## The same options in Rust

Rust keeps the same split between what is declared on the node and what is declared on the run. The node
side is the builder, and the run side is `RunConfig`:

```rust
// examples/quickstart/docs_snippet.rs — a node, its writes and the run config.
use langgraph_rs::{NodeOutput, Route, RunConfig, State, StateGraph, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let graph = StateGraph::<Counter>::new()
        .add_node("increment", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("increment")
        .add_conditional_edges("increment", |state: &Counter| {
            Ok(if state.value < 3 {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .unwrap();

    let output = graph
        .invoke(&Counter::default(), &RunConfig::new())
        .unwrap();
    assert_eq!(output.value, 3);
}
```

The node policy methods are additive on that builder: `add_node_with_retry(name, policy, node)`,
`add_node_with_timeout(name, policy, node)`, `set_cache(name, policy)` and `add_error_edge(from, handler)`
each return the builder, so a chain declares the whole policy in one expression. `CompiledGraph` then
reports what was declared: `retries()`, `timeout_of(node)`, `error_handler(node)`, `cache_policies()`,
`is_deferred(node)` and `node_metadata_for(node)`.

The compiled example set does not exercise retries, timeouts or caching, so no Rust snippet here shows
them; the signatures above are the whole surface, and the Python snippets on this page are the behavioural
reference for both languages.

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| A timeout on a sync Python node | `ValueError` at `compile()` | Make the node async, or use the Rust engine |
| Expecting `idle_timeout` to fire | The blocking engine stores it and never enforces it | Use `run_timeout` |
| A retry policy with no predicate | `RuntimeError` is not retried | Name the errors in `retry_on` |
| `max_attempts=1` | One attempt, no retry | Count the first execution when choosing the number |
| A handler that re-raises | The failure surfaces from the handler, not the original node | Decide the fallback value in the handler |
| Caching a node with side effects | The side effect happens once, the output is reused | Cache only pure nodes |
| A destination list that omits a real target | The jump fails validation | Keep the list next to the edges it mirrors |
| Reading a mutable global in a node | Parallel tasks race on it | Put the value in the state or the store |

## Next steps

- [Visualize your graph](visualize.md) — Render the graph as Mermaid, PNG or DOT
- [Overview](../persistence/index.md) — Checkpoints for a thread, stores for data that outlives it
- [Checkpointers](../persistence/checkpointers.md) — Save, inspect and resume a thread's state
