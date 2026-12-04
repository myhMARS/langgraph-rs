//! Shape of a small application: state in one module, wiring in another.
//!
//! Included verbatim by `docs/guides/application-structure.md`; kept compilable so the page cannot
//! drift from the API. Run it with `cargo run --example docs_app_structure`.

use langgraph_rs::{NodeOutput, RunConfig, StateGraph, StateSchema};

/// Everything the nodes read and write.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct AppState {
    pub question: String,
    pub answer: String,
}

impl langgraph_rs::State for AppState {
    fn schema() -> StateSchema {
        StateSchema::new()
            .last_value("question")
            .last_value("answer")
    }
}

/// The wiring: one place to see the control flow.
pub fn build_graph() -> langgraph_rs::Result<langgraph_rs::CompiledGraph<AppState>> {
    StateGraph::<AppState>::new()
        .add_node("answer", |state: &AppState| {
            Ok(NodeOutput::new().set("answer", format!("{}!", state.question)))
        })
        .set_entry_point("answer")
        .add_edge("answer", langgraph_rs::END)
        .compile()
}

fn main() -> langgraph_rs::Result<()> {
    let graph = build_graph()?;
    let input = AppState {
        question: "why".to_string(),
        answer: String::new(),
    };
    let output = graph.invoke(&input, &RunConfig::new())?;
    println!("{}", output.answer);
    Ok(())
}
