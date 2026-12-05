//! Prebuilt helpers mirroring LangGraph's `langgraph.prebuilt` basics:
//! `tools_condition`, `ToolNode` and `create_react_agent`.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::_internal::node::{NodeFn, NodeOutput};
use crate::_internal::state::{JsonState, StateSchema};
use crate::{END, Result, Route, StateGraph, reducers};

/// Node name used by [`tools_condition`] and [`create_react_agent`] for the tool executor.
pub const TOOLS: &str = "tools";

/// Route to `"tools"` when the last message asks for a tool, to `END` otherwise.
pub fn tools_condition(state: &JsonState) -> Route {
    tools_condition_with(state, "messages")
}

/// Like [`tools_condition`] with a custom messages channel name.
pub fn tools_condition_with(state: &JsonState, messages_key: &str) -> Route {
    let calls = state
        .get(messages_key)
        .and_then(Value::as_array)
        .and_then(|messages| messages.last())
        .and_then(|message| message_field(message, "tool_calls"))
        .and_then(Value::as_array);
    if calls.is_some_and(|calls| !calls.is_empty()) {
        Route::node(TOOLS)
    } else {
        Route::end()
    }
}

/// Read a field from a stored chat message.
///
/// Messages reach the engine either as LangChain constructor dicts (their fields under `kwargs`) or
/// as plain mappings, so both shapes are supported.
pub(crate) fn message_field<'a>(message: &'a Value, key: &str) -> Option<&'a Value> {
    message
        .get(key)
        .or_else(|| message.get("kwargs").and_then(|kwargs| kwargs.get(key)))
}

/// A named tool usable by [`ToolNode`].
///
/// The handler receives the model-supplied arguments plus the current state, so bindings can
/// inject `InjectedState` / `InjectedStore` parameters the way LangGraph's `ToolNode` does.
#[derive(Clone)]
pub struct ToolDefinition {
    name: String,
    run: ToolHandler,
}

/// Argument handler of a [`ToolDefinition`]: model arguments plus the current state.
pub type ToolHandler = Arc<dyn Fn(Value, &JsonState) -> Result<Value> + Send + Sync>;

impl std::fmt::Debug for ToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolDefinition")
            .field("name", &self.name)
            .finish()
    }
}

impl ToolDefinition {
    /// Build a tool from a name and an argument handler that ignores the graph state.
    pub fn new<F>(name: impl Into<String>, run: F) -> Self
    where
        F: Fn(Value) -> Result<Value> + Send + Sync + 'static,
    {
        Self::with_state(name, move |args, _state| run(args))
    }

    /// Build a tool whose handler also sees the current state (for injected arguments).
    pub fn with_state<F>(name: impl Into<String>, run: F) -> Self
    where
        F: Fn(Value, &JsonState) -> Result<Value> + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            run: Arc::new(run),
        }
    }

    /// Tool name used in `tool_calls`.
    pub fn name(&self) -> &str {
        &self.name
    }
}

struct ToolCallGuard;

impl Drop for ToolCallGuard {
    fn drop(&mut self) {
        crate::runtime::context::set_current_tool_call_id(None);
    }
}

/// Executes the `tool_calls` of the last message and appends tool result messages.
#[derive(Clone)]
pub struct ToolNode {
    tools: Arc<HashMap<String, ToolDefinition>>,
    /// Tool names in construction order, used by LangGraph's "not a valid tool" message.
    names: Arc<Vec<String>>,
    messages_key: String,
    /// Maps a tool failure message to the `ToolMessage` content; `None` propagates the error
    /// (LangGraph's `handle_tool_errors`).
    error_policy: Option<ToolErrorPolicy>,
    /// Node-level store for `InjectedStore` tools (LangGraph `ToolNode(store=...)`).
    store: Option<Arc<dyn crate::BaseStore>>,
}

/// Maps a tool failure message to the `ToolMessage` content (`None` propagates the error).
pub type ToolErrorPolicy = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// LangGraph's default error message for a failed tool call.
pub fn default_tool_error_policy() -> ToolErrorPolicy {
    Arc::new(|message: &str| Some(format_tool_error(message)))
}

/// Format a tool failure the way LangGraph's default `handle_tool_errors` does.
///
/// Argument-validation failures arrive already formatted with LangGraph's invocation template;
/// other failures use the generic "Error: ..." template.
fn format_tool_error(message: &str) -> String {
    let cleaned = crate::_internal::error::strip_hidden_marker(message);
    if cleaned.starts_with("Error invoking tool '") || cleaned.starts_with("Error executing tool '")
    {
        return cleaned.to_string();
    }
    format!("Error: {cleaned}\n Please fix your mistakes.")
}

/// LangGraph's *default* `handle_tool_errors` policy: only argument-validation failures become
/// `ToolMessage`s; an exception raised by the tool itself propagates and fails the node.
pub fn validation_only_tool_error_policy() -> ToolErrorPolicy {
    Arc::new(|message: &str| {
        #[cfg(feature = "python")]
        {
            use pyo3::prelude::*;
            let validation = pyo3::Python::attach(|py| {
                let Some(exception) = crate::adapters::python::convert::python_error_id(message)
                    .and_then(|id| crate::adapters::python::convert::peek_python_error(py, id))
                else {
                    return false;
                };
                let name = exception
                    .bind(py)
                    .get_type()
                    .name()
                    .ok()
                    .and_then(|name| name.extract::<String>().ok())
                    .unwrap_or_default();
                matches!(name.as_str(), "ValidationError" | "ToolInvocationError")
            });
            if validation {
                return Some(format_tool_error(message));
            }
            None
        }
        #[cfg(not(feature = "python"))]
        {
            let _ = message;
            None
        }
    })
}

impl std::fmt::Debug for ToolNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolNode")
            .field("tools", &self.tools.keys().collect::<Vec<_>>())
            .field("messages_key", &self.messages_key)
            .field("handles_tool_errors", &self.error_policy.is_some())
            .finish()
    }
}

/// A UUID-shaped id for a tool message, like the ones `langchain_core` generates.
///
/// `ToolMessage`s created by LangGraph carry an id, and the `tools` stream event exposes the same
/// message object. Generating it here keeps the state message and the streamed event identical.
fn new_message_id(seed: &str) -> String {
    use std::hash::{Hash, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    seed.hash(&mut hasher);
    millis.hash(&mut hasher);
    sequence.hash(&mut hasher);
    let tail = hasher.finish();
    // 32 hex digits in the UUID grouping: 8-4-4-4-12. The version/variant nibbles are set so the id
    // is a valid UUID, like the ones `langchain_core` generates.
    let mut hex = format!(
        "{:08x}{:08x}{:08x}{:08x}",
        millis & 0xffff_ffff,
        (sequence as u32) ^ (std::process::id() << 8),
        (tail >> 32) & 0xffff_ffff,
        tail & 0xffff_ffff
    )
    .into_bytes();
    if hex.len() == 32 {
        hex[12] = b'4';
        hex[16] = b'8';
    }
    let hex = String::from_utf8_lossy(&hex);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

impl ToolNode {
    /// Build a tool node from tool definitions.
    pub fn new<I>(tools: I) -> Self
    where
        I: IntoIterator<Item = ToolDefinition>,
    {
        let tools: Vec<ToolDefinition> = tools.into_iter().collect();
        let names = Arc::new(tools.iter().map(|tool| tool.name().to_string()).collect());
        let tools = tools
            .into_iter()
            .map(|tool| (tool.name().to_string(), tool))
            .collect();
        Self {
            tools: Arc::new(tools),
            names,
            messages_key: "messages".to_string(),
            error_policy: Some(validation_only_tool_error_policy()),
            store: None,
        }
    }

    /// Channel that stores the message list.
    pub fn messages_key(mut self, key: impl Into<String>) -> Self {
        self.messages_key = key.into();
        self
    }

    /// Channel name holding the message list.
    pub fn messages_key_name(&self) -> &str {
        &self.messages_key
    }

    /// How tool failures are reported (LangGraph's `handle_tool_errors`).
    ///
    /// `None` propagates the exception; a policy maps the failure message to the content of an
    /// error `ToolMessage`.
    pub fn error_policy(mut self, policy: Option<ToolErrorPolicy>) -> Self {
        self.error_policy = policy;
        self
    }

    /// Node-level store used for `InjectedStore` parameters.
    pub fn store(mut self, store: Option<Arc<dyn crate::BaseStore>>) -> Self {
        self.store = store;
        self
    }

    /// Execute the tool calls for `state`.
    pub fn execute(&self, state: &JsonState) -> Result<NodeOutput> {
        let Some(messages) = state.get(&self.messages_key).and_then(Value::as_array) else {
            return Ok(NodeOutput::new());
        };
        let Some(calls) = messages
            .last()
            .and_then(|message| message_field(message, "tool_calls"))
            .and_then(Value::as_array)
        else {
            return Ok(NodeOutput::new());
        };
        let mut results = Vec::with_capacity(calls.len());
        for call in calls {
            let name = call
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let id = call
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let args = call.get("args").cloned().unwrap_or(Value::Null);
            // `stream_mode="tools"` events, mirroring LangGraph's `StreamToolCallHandler`.
            let _ = crate::runtime::context::push_tool_event(json!({
                "event": "tool-started",
                "tool_call_id": id,
                "tool_name": name,
                "input": args,
            }));
            let (content, failed) = {
                crate::runtime::context::set_current_tool_call_id(Some(id.clone()));
                let _guard = ToolCallGuard;
                match self.tools.get(&name) {
                    Some(tool) => match crate::runtime::context::with_store_override(
                        self.store.clone(),
                        || (tool.run)(args.clone(), state),
                    ) {
                        Ok(value) => (
                            match value {
                                Value::String(text) => text,
                                other => other.to_string(),
                            },
                            None,
                        ),
                        Err(error) => {
                            // Interrupts (and other control-flow errors) are not tool failures: they
                            // must reach the engine so the graph can pause.
                            if matches!(error, crate::_internal::error::Error::Interrupt(_)) {
                                return Err(error);
                            }
                            let detail = error.to_string();
                            // A rejected `interrupt(response_schema=...)` resume is not a tool failure:
                            // LangGraph re-raises it so the graph stays paused.
                            #[cfg(feature = "python")]
                            if crate::adapters::python::convert::is_invalid_resume_error(&detail) {
                                return Err(error);
                            }
                            match &self.error_policy {
                                Some(policy) => match policy(&detail) {
                                    Some(content) => (content, Some(detail)),
                                    // The policy declined this error, so it propagates.
                                    None => return Err(error),
                                },
                                None => return Err(error),
                            }
                        }
                    },
                    None => (
                        format!(
                            "Error: {name} is not a valid tool, try one of [{}].",
                            self.names.join(", ")
                        ),
                        Some(format!("unknown tool `{name}`")),
                    ),
                }
            };
            let errored = failed.is_some();
            let mut message = json!({
                "role": "tool",
                "id": new_message_id(&format!("{name}:{id}")),
                "tool_call_id": id,
                "name": name,
                "content": content,
            });
            if errored {
                // LangGraph marks a failed tool call on the `ToolMessage`.
                message["status"] = Value::String("error".to_string());
            }
            // LangGraph's `tool-finished` payload carries the `ToolMessage` itself, not the raw
            // return value, so emit the same message the state receives.
            match failed {
                Some(message_) => {
                    let _ = crate::runtime::context::push_tool_event(json!({
                        "event": "tool-error",
                        "tool_call_id": id,
                        "message": message_,
                    }));
                }
                None => {
                    let _ = crate::runtime::context::push_tool_event(json!({
                        "event": "tool-finished",
                        "tool_call_id": id,
                        "output": message,
                    }));
                }
            }
            results.push(message);
        }
        Ok(NodeOutput::new().update(&self.messages_key, Value::Array(results)))
    }

    /// Build a node function suitable for [`StateGraph::add_node`].
    pub fn node(&self) -> NodeFn<JsonState> {
        let node = self.clone();
        Arc::new(move |state: &JsonState| node.execute(state))
    }
}

/// Build a minimal ReAct agent: `agent` (the model node) ↔ `tools`.
pub fn create_react_agent<I>(model: NodeFn<JsonState>, tools: I) -> StateGraph<JsonState>
where
    I: IntoIterator<Item = ToolDefinition>,
{
    let tool_node = ToolNode::new(tools);
    StateGraph::<JsonState>::with_schema(
        StateSchema::declared_channels()
            .with_reducer("messages", reducers::messages())
            .with_managed_values(),
    )
    .add_node("agent", move |state: &JsonState| {
        let output = model(state)?;
        if crate::remaining_steps().is_some_and(|remaining| remaining <= 2) {
            let calls_tools = output
                .updates_map()
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|messages| messages.last())
                .and_then(|message| message_field(message, "tool_calls"))
                .and_then(Value::as_array)
                .is_some_and(|calls| !calls.is_empty());
            if calls_tools {
                let mut guarded = NodeOutput::new();
                for (channel, value) in output.updates_map() {
                    if channel != "messages" {
                        guarded = guarded.update(channel.clone(), value.clone());
                    }
                }
                return Ok(guarded.update(
                    "messages",
                    json!([{
                        "role": "assistant",
                        "content": "Sorry, need more steps to process this request.",
                    }]),
                ));
            }
        }
        Ok(output)
    })
    .add_node(TOOLS, move |state: &JsonState| tool_node.execute(state))
    .set_entry_point("agent")
    .add_conditional_edges("agent", |state: &JsonState| Ok(tools_condition(state)))
    .add_edge(TOOLS, "agent")
}

/// LangGraph's `END` marker (re-exported for prebuilt users).
pub const END_MARKER: &str = END;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tools_condition_checks_the_last_message() {
        let mut state = JsonState::new();
        state.insert(
            "messages".to_string(),
            json!([{ "role": "assistant", "tool_calls": [{ "id": "1", "name": "add" }] }]),
        );
        let route = tools_condition(&state);
        assert_eq!(route.targets(), [TOOLS]);
        state.insert("messages".to_string(), json!([{ "role": "assistant" }]));
        assert!(tools_condition(&state).is_end());
    }
}
