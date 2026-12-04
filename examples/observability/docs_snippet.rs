//! Trace sink wiring, compiled so the observability page cannot drift from the API.
//!
//! Run it with `cargo run --example docs_observability`.

use std::sync::Arc;

use langgraph_rs::{Kernel, NodeExecution, NodeOutput, RunConfig, StateGraph, StateSchema};

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct State {
    pub n: i64,
}

impl langgraph_rs::State for State {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("n")
    }
}

fn main() -> langgraph_rs::Result<()> {
    // Every finished node execution is delivered to the sink.
    let sink = Arc::new(|execution: &NodeExecution| {
        eprintln!(
            "node={} step={} millis={} attempts={}",
            execution.node, execution.step, execution.duration_millis, execution.attempts
        );
    });
    let kernel = Kernel::builder().with_trace_sink(sink).build();

    let graph = StateGraph::<State>::new()
        .add_node("bump", |state: &State| {
            Ok(NodeOutput::new().set("n", state.n + 1))
        })
        .set_entry_point("bump")
        .add_edge("bump", langgraph_rs::END)
        .compile()?;

    let outcome = graph.run(&State { n: 0 }, &RunConfig::new())?;
    eprintln!(
        "executions={} tokens={}",
        outcome.report.executions().len(),
        outcome.report.total_tokens()
    );
    let _ = kernel;
    Ok(())
}
