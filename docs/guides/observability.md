# Observability

<p class="subtitle">Stream modes, checkpoint history and per-node records in Rust.</p>

A run leaves three kinds of record: chunks emitted while it runs, checkpoints written as super-steps
complete, and per-node execution records that the Rust side collects. Each answers a different question —
what is happening now, what happened in a past thread, and what the run cost.

## Three records of one run

The three sinks are independent: a deployment can use any of them without the others.

<figure class="dg">
--8<-- "snippets/diagrams/obs-run-sinks.svg"
<figcaption><strong>Figure 1.</strong> One run feeding three sinks: stream chunks while it executes, checkpoints for history, and per-node trace records with usage totals.</figcaption>
</figure>

Reading the diagram left to right: the same super-step loop produces all three. The chunk stream is
transient — a consumer that is not connected misses it. The checkpoint is durable and is the only record that
survives the process. The trace record is in-process bookkeeping: one entry per node execution, carrying the
duration, the attempt count, whether it was served from cache, and the usage the node reported.

## While it runs: stream modes

A stream chunk is a message about the run in progress. The eight modes are `values`, `updates`, `custom`,
`messages`, `debug`, `tasks`, `checkpoints` and `tools`.

`debug` is the closest thing to a trace: it emits a checkpoint entry, a task entry and a task result per
step, each with a timestamp.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="debug"):
    print(sorted(chunk))          # ['payload', 'step', 'timestamp', 'type']
    print(chunk["type"])          # checkpoint
    break
```

`tasks` narrows the same information to task start and end, which is what a progress list needs: each start
carries `name`, `input` and `triggers`, and each end carries `result`, `error` and `interrupts`. `values`
reports state rather than events, and `updates` reports the writes of each node. Several modes can be
requested at once; a request that names more than one yields `(mode, chunk)` pairs.

## After it runs: checkpoint history

A checkpoint is the durable record. Every super-step appends one, and the history is ordered newest first.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": state["n"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "audit"}}
app.invoke({"n": 0}, config)

rows = list(app.get_state_history(config))
print(len(rows))                       # 3: input, then one per super-step
print(sorted(rows[0].metadata))        # ['parents', 'source', 'step']
print(rows[0].values)                  # {'n': 1}
```

`metadata` carries `step`, `source` and `parents`; `values` is the state at that point. The `source` field is
what distinguishes an input checkpoint from a loop checkpoint, which is how a reader finds the start of a
thread. `get_state_history(before=..., limit=...)` pages through a long thread without loading it all.

## In Rust: trace sinks and RunReport

The native API returns a report alongside the state. `RunReport` holds one `NodeExecution` per node execution —
duration, attempts, cached flag, optional error and optional `Usage` — with helpers for totals and per-node
aggregation.

```rust
// Adapted from examples/observability/docs_snippet.rs: the kernel is passed to
// compile_with, so the sink is installed on the graph and the run reaches it.
use std::sync::Arc;

use langgraph_rs::{
    CompileOptions, Kernel, NodeExecution, NodeOutput, RunConfig, StateGraph, StateSchema,
};

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct Count {
    n: i64,
}

impl langgraph_rs::State for Count {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("n")
    }
}

fn main() -> langgraph_rs::Result<()> {
    let sink = Arc::new(|execution: &NodeExecution| {
        eprintln!(
            "node={} step={} millis={} attempts={}",
            execution.node, execution.step, execution.duration_millis, execution.attempts
        );
    });
    let kernel = Kernel::builder().with_trace_sink(sink).build();

    let graph = StateGraph::<Count>::new()
        .add_node("bump", |state: &Count| {
            Ok(NodeOutput::new().set("n", state.n + 1))
        })
        .set_entry_point("bump")
        .add_edge("bump", langgraph_rs::END)
        .compile_with(CompileOptions::new().with_kernel(kernel))?;

    let outcome = graph.run(&Count::default(), &RunConfig::new())?;
    eprintln!(
        "executions={} tokens={}",
        outcome.report.executions().len(),
        outcome.report.total_tokens()
    );
    Ok(())
}
```

The sink receives one record per finished node execution. A closure qualifies because `TraceSink` is
implemented for `Fn(&NodeExecution)`, so forwarding to a log, a metrics registry or an OpenTelemetry exporter
is a function rather than a trait object.

Consumption is reported by the node itself. A node that calls a model records what the model reported with
`record_usage` or `record_tokens`, and `NodeOutput::with_usage` attaches the same information to the writes.
`outcome.report.total_tokens()`, `total_cost_usd()` and `usage_by_node()` then aggregate without the engine
knowing anything about the provider.

## Choosing a level

| Question | Record | Choose when |
|---|---|---|
| Which step is running now | `stream_mode="tasks"` | A UI or a progress log needs live state |
| What did each node write | `stream_mode="updates"` | A caller needs the deltas rather than the state |
| What did the graph see at step 2 | Checkpoint history | Debugging a past run, or replaying from a point |
| How long did each node take | `RunReport` | Tuning a Rust deployment |
| What did the run cost | `RunReport` usage | Billing or a cost budget |
| Every finished node, continuously | `TraceSink` | Metrics, tracing or audit in Rust |

## What is not built in

- No LangSmith client and no vendor exporter. `TraceSink` and `RunReport` are the extension points.
- The Python binding does not expose `RunReport`; per-node consumption is a Rust-side capability in this
  release. Python callers read the stream and the checkpoint history instead.
- Server-sent events are not a runtime feature: the stream is push-based, and turning it into a wire
  protocol is the application's job ([Run a local server](local-server.md)).

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| Reading `debug` for state | Chunks carry events, not the merged state | Use `values` or the checkpoint |
| Assuming `get_state_history` is oldest first | The newest checkpoint is first | Reverse it, or page backwards |
| A `TraceSink` built but never attached | No record arrives | Pass the kernel to `compile_with` |
| Counting attempts from `executions().len()` | A retried node reports one entry, not one per attempt | Read the `attempts` field of that entry |
| Expecting usage without reporting it | Totals stay zero | Call `record_usage` or `record_tokens` in the node |
| Logging every chunk in production | Volume grows with token count | Filter by mode before writing |

## Next steps

- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Frontend integration](frontend.md) — The stream modes a user interface subscribes to
- [Studio and Agent Chat UI](studio.md) — Integrating with Studio and chat UIs through the HTTP layer
