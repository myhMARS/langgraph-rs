//! Which input keys and node writes a schema keeps: declared schemas drop the rest,
//! `dynamic()` schemas stay permissive even after a reducer is declared.

use std::sync::Arc;

use langgraph_rs::{
    CompileOptions, InMemorySaver, JsonState, NodeOutput, RunConfig, START, StateGraph,
    StateSchema, json,
};

fn json_state(pairs: (&str, i64), extra: (&str, &str)) -> JsonState {
    let mut map = serde_json::Map::new();
    map.insert(pairs.0.to_string(), json!(pairs.1));
    map.insert(extra.0.to_string(), json!(extra.1));
    JsonState(map)
}

fn graph_with_schema(schema: StateSchema) -> langgraph_rs::CompiledGraph<JsonState> {
    StateGraph::<JsonState>::with_schema(schema)
        .add_node("bump", |state: &JsonState| {
            let count: i64 = state.get_as("count").unwrap_or_default();
            Ok(NodeOutput::new()
                .set("count", count + 1)
                .set("log", json!([format!("count={}", count + 1)])))
        })
        .add_edge(START, "bump")
        .set_finish_point("bump")
        .compile_with(CompileOptions::new().with_checkpointer(Arc::new(InMemorySaver::new())))
        .expect("graph compiles")
}

/// A `dynamic()` schema keeps ad-hoc channels even when it also declares a reducer, so a Rust
/// caller can pass the whole state back in (the native API has no partial-input merging).
#[test]
fn dynamic_schema_keeps_undeclared_input_channels() {
    let graph = graph_with_schema(
        StateSchema::dynamic().with_reducer("log", langgraph_rs::reducers::append()),
    );
    let config = RunConfig::new().with_thread("dynamic");
    let state = graph
        .invoke(&json_state(("count", 5), ("extra", "kept")), &config)
        .expect("graph runs");
    assert_eq!(state.get_as::<i64>("count"), Some(6));
    assert_eq!(state.get_as::<String>("extra").as_deref(), Some("kept"));
}

/// A schema that declares channels drops input keys naming no channel, like LangGraph's
/// `StateGraph(SomeSchema)`.
#[test]
fn declared_schema_drops_undeclared_input_channels() {
    let graph = graph_with_schema(
        StateSchema::declared_channels().with_reducer("log", langgraph_rs::reducers::append()),
    );
    // "count" is undeclared: the input value is dropped (the node reads the default 0) and the
    // node's own write is dropped too, exactly like LangGraph.
    let state = graph
        .invoke(
            &json_state(("count", 5), ("extra", "dropped")),
            &RunConfig::new().with_thread("declared"),
        )
        .expect("graph runs");
    assert_eq!(state.get_as::<i64>("count"), None);
    assert_eq!(state.get_as::<String>("extra"), None);
    assert_eq!(
        state.get_as::<Vec<String>>("log").as_deref(),
        Some(&["count=1".to_string()][..])
    );
}

/// The declared list of channels is what counts, and writes to other channels are ignored.
#[test]
fn declared_schema_keeps_declared_channels() {
    let graph = graph_with_schema(
        StateSchema::declared_channels()
            .last_value("count")
            .with_reducer("log", langgraph_rs::reducers::append()),
    );
    let state = graph
        .invoke(
            &json_state(("count", 5), ("extra", "dropped")),
            &RunConfig::new().with_thread("declared2"),
        )
        .expect("graph runs");
    assert_eq!(state.get_as::<i64>("count"), Some(6));
    assert_eq!(state.get_as::<String>("extra"), None);
}
