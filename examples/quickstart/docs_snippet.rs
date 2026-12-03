//! The Rust quickstart from the documentation.
//!
//! `docs/getting-started/quickstart.md` includes this file verbatim (via `pymdownx.snippets`), so
//! the snippet on the site is exactly what `cargo run --example docs_quickstart` executes:
//!
//! ```text
//! cargo run --example docs_quickstart
//! ```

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
    println!("{{\"value\": {}}}", output.value);
}
