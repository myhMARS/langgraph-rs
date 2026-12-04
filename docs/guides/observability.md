# Observability

<p class="subtitle">Stream modes, checkpoint history and per-node records in Rust.</p>

A run can be observed at three levels: the chunks it emits while it runs, the history it leaves in a
checkpointer, and the per-node records the Rust side collects. Which one to use depends on whether the
question is "what is happening now", "what happened", or "what did it cost".

## Three levels of observation

Each level answers a different question: what is happening now, what happened in a past thread, and
what the run cost.

```mermaid
flowchart TB
    subgraph live["while it runs"]
        debug["stream_mode debug<br/>every step and task"]
        tasks["stream_mode tasks<br/>timings per node"]
    end
    subgraph after["after it runs"]
        history["get_state_history<br/>checkpoints with metadata"]
    end
    subgraph native["Rust side"]
        report["RunReport<br/>duration and usage"]
        sink["TraceSink<br/>one record per execution"]
    end
    live --> logs["logs and metrics"]
    after --> logs
    report --> sink
    sink --> logs
```

## While it runs: stream modes

`stream_mode="debug"` reports every super-step and every task as a structured payload, which is the
closest thing to a trace the Python API exposes:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", lg.END)

app = graph.compile()
for chunk in app.stream({"n": 0}, stream_mode="debug"):
    print(sorted(chunk))          # ['payload', 'step', 'timestamp', 'type']
    break
```

`stream_mode="tasks"` narrows this to task start and end, which is enough to time each node from
outside. `values` and `updates` report state rather than events ([Streaming](streaming.md)).

## After it runs: checkpointer history

With a checkpointer, every super-step is a row: `metadata` carries `step`, `source` and `parents`, and
`values` is the state at that point.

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
print(len(rows))                                 # 3: input, superstep, end
print(sorted(rows[0].metadata))                  # ['parents', 'source', 'step']
```

This is the durable record: it survives the process and answers "what state did this run see at step 2".

## In Rust: per-node records and trace sinks

The native API returns a report alongside the state. `RunReport` holds one `NodeExecution` per node
(attempts, duration, cached flag, optional `Usage`), with helpers for totals:

```rust
let outcome = graph.run(&input, &RunConfig::new())?;
println!("{} tokens, ${:.6}", outcome.report.total_tokens(), outcome.report.total_cost_usd());
for (node, usage) in outcome.report.usage_by_node() {
    println!("{node}: {} tokens", usage.total_tokens());
}
```

Consumption is reported by the node itself (`NodeOutput::with_usage`), so a node that calls a model
records what the model reported.

For continuous tracing, implement `TraceSink` and attach it to the kernel; every finished node
execution is delivered to it. The example below is compiled by CI (`cargo run --example docs_observability`):

```rust
--8<-- "examples/observability/docs_snippet.rs"
```

The sink is a plain function or a type implementing `TraceSink`; forwarding records to logs, metrics or
OpenTelemetry is the adapter's job, not the engine's.

## What is not built in

- No LangSmith client and no vendor exporter. `TraceSink` and `RunReport` are the extension points.
- The Python API does not expose `RunReport`; per-node consumption is a Rust-side capability in this
  release.
- `runtime.execution_info` is present only when the caller supplies it; it is `None` for a plain
  `invoke`.

## Next steps

- [Backward compatibility](backward-compatibility.md) — Deploying a new graph version without breaking paused threads
- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
- [Minimal state graph](../examples/minimal-state-graph.md) — The smallest complete graph: START, one node, END
