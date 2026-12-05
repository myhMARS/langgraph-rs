//! Shared result types for the sync and async Pregel loops.
//!
//! Both runtimes compute the same kind of transition after a superstep. Keeping the
//! shape in one place is the first step towards one loop with pluggable execution
//! backends.

use std::collections::HashSet;

use serde_json::Value;

use crate::_internal::error::{Error, Result};
use crate::_internal::error::{Interrupt, NodeFailure};
use crate::_internal::node::{NodeOutput, Task};
use crate::_internal::ports::TraceSink;
use crate::_internal::state::ChannelUpdate;
use crate::_internal::stream::StreamChunk;
use crate::_internal::usage::{NodeExecution, RunOutcome, RunReport, Usage};

/// Everything one superstep's node outcomes contribute to the run.
#[derive(Debug, Default)]
pub(crate) struct ProcessedResults {
    pub(crate) channel_updates: Vec<ChannelUpdate>,
    pub(crate) replacements: Vec<(String, Value)>,
    pub(crate) next_tasks: Vec<Task>,
    pub(crate) goto_targets: Vec<(String, String)>,
    pub(crate) executed: Vec<String>,
    pub(crate) goto_nodes: HashSet<String>,
}

/// Merge per-attempt usage into one entry for a node execution.
pub(crate) fn merge_usage(usage: Vec<Usage>) -> Option<Usage> {
    let mut combined: Option<Usage> = None;
    for item in usage {
        combined.get_or_insert_with(Usage::new).merge(&item);
    }
    combined
}

/// Successful result of one node execution.
#[derive(Debug)]
pub(crate) struct TaskResult {
    pub(crate) id: String,
    pub(crate) node: String,
    pub(crate) output: NodeOutput,
    pub(crate) custom: Vec<Value>,
    pub(crate) tools: Vec<Value>,
    pub(crate) messages: Vec<Value>,
    /// Metadata for automatically forwarded node messages.
    pub(crate) message_metadata: serde_json::Map<String, Value>,
    pub(crate) usage: Vec<Usage>,
    pub(crate) duration_millis: u64,
    pub(crate) attempts: u32,
    pub(crate) cached: bool,
    pub(crate) input: Option<Value>,
}

/// Permanent failure of one node execution.
#[derive(Debug)]
pub(crate) struct TaskFailure {
    pub(crate) id: String,
    pub(crate) failure: NodeFailure,
    pub(crate) usage: Vec<Usage>,
    pub(crate) duration_millis: u64,
    pub(crate) input: Option<Value>,
}

/// Outcome of one scheduled task.
pub(crate) enum TaskOutcome {
    Ok(Box<TaskResult>),
    Interrupted(Interrupt),
    Failed(Box<TaskFailure>),
}

/// Read-only graph information the shared outcome processing needs.
pub(crate) trait OutcomeGraph {
    fn trace_sinks(&self) -> &[std::sync::Arc<dyn TraceSink>];
    fn error_handler(&self, node: &str) -> Option<&str>;
    fn has_node(&self, node: &str) -> bool;
    fn destinations_of(&self, node: &str) -> Option<&[String]>;
    fn record_parent_command(
        &self,
        updates: Vec<(String, Value)>,
        replaces: Vec<(String, Value)>,
        goto: Vec<String>,
    );
    fn has_parent_command(&self) -> bool;
}

/// Process a superstep's outcomes into channel writes, scheduled tasks and stream events.
pub(crate) fn process_outcomes<G: OutcomeGraph + ?Sized>(
    graph: &G,
    outcomes: Vec<TaskOutcome>,
    step: usize,
    report: &mut RunReport,
    sink: &mut dyn FnMut(StreamChunk),
    emit: bool,
) -> Result<ProcessedResults> {
    let mut channel_updates: Vec<ChannelUpdate> = Vec::new();
    let mut replacements: Vec<(String, Value)> = Vec::new();
    let mut next_tasks: Vec<Task> = Vec::new();
    let mut goto_targets: Vec<(String, String)> = Vec::new();
    let mut executed: Vec<String> = Vec::new();
    let mut goto_nodes: HashSet<String> = HashSet::new();
    let mut routed_handlers: HashSet<String> = HashSet::new();

    for outcome in outcomes {
        match outcome {
            TaskOutcome::Interrupted(_) => {
                unreachable!("interrupts are handled before processing outcomes");
            }
            TaskOutcome::Failed(task_failure) => {
                let TaskFailure {
                    id,
                    failure,
                    usage,
                    duration_millis,
                    input,
                } = *task_failure;
                let execution = NodeExecution {
                    node: failure.node.clone(),
                    step,
                    duration_millis,
                    attempts: failure.attempts,
                    cached: false,
                    error: Some(failure.message.clone()),
                    usage: merge_usage(usage),
                };
                if emit {
                    sink(StreamChunk::Usage {
                        execution: execution.clone(),
                    });
                }
                for trace_sink in graph.trace_sinks() {
                    trace_sink.record(&execution);
                }
                report.record(execution);

                sink(StreamChunk::Task {
                    step,
                    id: id.clone(),
                    node: failure.node.clone(),
                    input,
                    result: None,
                    error: Some(failure.clone()),
                    started: false,
                    interrupts: Vec::new(),
                    triggers: Vec::new(),
                });

                match graph.error_handler(&failure.node) {
                    Some(handler) if routed_handlers.insert(handler.to_string()) => {
                        next_tasks.push(Task {
                            id: crate::_internal::node::new_task_id(handler),
                            node: handler.to_string(),
                            input: None,
                            resume: None,
                            resume_history: Vec::new(),
                            error: Some(failure),
                            timeout_millis: None,
                            interrupted: false,
                            triggers: Vec::new(),
                            push_index: None,
                            schedule_index: None,
                            push: false,
                            checkpoint_id: None,
                        });
                    }
                    Some(_) => {}
                    None => {
                        return Err(Error::Node {
                            node: failure.node.clone(),
                            message: format!(
                                "{} (failed after {} attempt(s))",
                                failure.message, failure.attempts
                            ),
                        });
                    }
                }
            }
            TaskOutcome::Ok(result) => {
                let TaskResult {
                    id,
                    node,
                    output,
                    custom,
                    tools,
                    messages,
                    message_metadata,
                    usage,
                    duration_millis,
                    attempts,
                    cached,
                    input,
                } = *result;
                executed.push(node.clone());
                if emit {
                    for value in custom {
                        sink(StreamChunk::Custom {
                            node: node.clone(),
                            value,
                        });
                    }
                    for value in tools {
                        sink(StreamChunk::Tool {
                            node: node.clone(),
                            value,
                        });
                    }
                    for message in messages {
                        sink(StreamChunk::Message {
                            node: node.clone(),
                            message,
                            metadata: message_metadata.clone(),
                        });
                    }
                }

                let execution = NodeExecution {
                    node: node.clone(),
                    step,
                    duration_millis,
                    attempts,
                    cached,
                    error: None,
                    usage: merge_usage(usage),
                };
                sink(StreamChunk::Usage {
                    execution: execution.clone(),
                });
                for trace_sink in graph.trace_sinks() {
                    trace_sink.record(&execution);
                }
                report.record(execution);

                // LangGraph reports a node's writes first and the task's own result after it, so
                // the result chunk is emitted once the updates chunk is out.
                let task_result = if emit {
                    let updates = output.updates_map();
                    if updates.is_empty() {
                        None
                    } else {
                        Some(Value::Object(
                            updates
                                .iter()
                                .map(|(channel, value)| (channel.clone(), value.clone()))
                                .collect(),
                        ))
                    }
                } else {
                    None
                };
                if output.is_parent() {
                    let (updates, replaces, goto, _sends) = output.into_parts();
                    graph.record_parent_command(
                        updates.into_iter().collect::<Vec<_>>(),
                        replaces.into_iter().collect::<Vec<_>>(),
                        goto,
                    );
                    continue;
                }
                let (updates, replaces, goto, sends) = output.into_parts();
                if !updates.is_empty() || !replaces.is_empty() {
                    if emit {
                        // LangGraph reports a node's writes as one update entry; a subgraph node
                        // writes replacements, so both kinds feed the chunk.
                        let mut written = serde_json::Map::new();
                        for (channel, value) in &updates {
                            written.insert(channel.clone(), value.clone());
                        }
                        for (channel, value) in &replaces {
                            written.insert(channel.clone(), value.clone());
                        }
                        sink(StreamChunk::Updates {
                            step,
                            id: id.clone(),
                            node: node.clone(),
                            update: Value::Object(written),
                        });
                    }
                    for (channel, value) in updates {
                        channel_updates.push(ChannelUpdate {
                            channel,
                            value,
                            node: node.clone(),
                        });
                    }
                }
                if emit {
                    sink(StreamChunk::Task {
                        step,
                        id: id.clone(),
                        node: node.clone(),
                        input: input.clone(),
                        result: task_result,
                        error: None,
                        started: false,
                        interrupts: Vec::new(),
                        triggers: Vec::new(),
                    });
                }
                for (channel, value) in replaces {
                    replacements.push((channel, value));
                }
                for target in goto {
                    goto_nodes.insert(node.clone());
                    goto_targets.push((target, node.clone()));
                }
                for send in sends {
                    let input = match send.arg {
                        None | Some(Value::Null) => None,
                        Some(Value::Object(map)) => Some(map),
                        Some(other) => {
                            return Err(Error::routing(
                                &node,
                                format!(
                                    "Send toward `{}` needs a JSON object arg, found `{other}`",
                                    send.node
                                ),
                            ));
                        }
                    };
                    if !graph.has_node(&send.node) {
                        // LangGraph logs a warning and drops the send instead of failing the run.
                        crate::pregel::scheduling::warn_unknown_destination(&node, &send.node);
                        continue;
                    }
                    if let Some(allowed) = graph.destinations_of(&node) {
                        if !allowed.iter().any(|candidate| candidate == &send.node) {
                            return Err(Error::routing(
                                &node,
                                format!("`{}` is not a declared destination", send.node),
                            ));
                        }
                    }
                    next_tasks.push(Task {
                        id: crate::_internal::node::new_task_id(send.node.as_str()),
                        node: send.node,
                        input,
                        resume: None,
                        resume_history: Vec::new(),
                        error: None,
                        timeout_millis: send.timeout_millis,
                        interrupted: false,
                        triggers: Vec::new(),
                        push_index: None,
                        schedule_index: None,
                        push: true,
                        checkpoint_id: None,
                    });
                }
            }
        }
    }

    Ok(ProcessedResults {
        channel_updates,
        replacements,
        next_tasks,
        goto_targets,
        executed,
        goto_nodes,
    })
}

/// Pending channel writes of the successful tasks in a superstep.
pub(crate) fn collect_pending_writes(
    tasks: &[Task],
    outcomes: &[TaskOutcome],
) -> Vec<crate::checkpoint::PendingWrite> {
    let mut writes = Vec::new();
    for (task, outcome) in tasks.iter().zip(outcomes) {
        let TaskOutcome::Ok(result) = outcome else {
            continue;
        };
        for (channel, value) in result.output.updates_map() {
            writes.push(crate::checkpoint::PendingWrite {
                task_id: task.id.clone(),
                node: task.node.clone(),
                channel: channel.clone(),
                value: value.clone(),
                replace: false,
            });
        }
        for (channel, value) in result.output.replaces_map() {
            writes.push(crate::checkpoint::PendingWrite {
                task_id: task.id.clone(),
                node: task.node.clone(),
                channel: channel.clone(),
                value: value.clone(),
                replace: true,
            });
        }
    }
    writes
}

/// Convert the working state into the run outcome, applying the output filter and
/// stamping the total duration.
pub(crate) fn finish<S: crate::_internal::state::State>(
    state: S,
    schema: &crate::_internal::state::StateSchema,
    mut report: RunReport,
    started: std::time::Instant,
) -> Result<RunOutcome<S>> {
    report.total_duration_millis = started.elapsed().as_millis() as u64;
    let state = if schema.has_output_filter() {
        let values = crate::_internal::state::state_to_values(&state)?;
        crate::_internal::state::values_to_state::<S>(&schema.output_values(&values))?
    } else {
        state
    };
    Ok(RunOutcome { state, report })
}

/// Interrupts raised by a superstep, in task order.
pub(crate) fn interrupts_from(outcomes: &[TaskOutcome]) -> Vec<Interrupt> {
    outcomes
        .iter()
        .filter_map(|outcome| match outcome {
            TaskOutcome::Interrupted(interrupt) => Some(interrupt.clone()),
            _ => None,
        })
        .collect()
}

/// Combine replayed interrupted tasks with newly scheduled tasks by task id.
pub(crate) fn merge_interrupted_tasks(
    tasks: &[Task],
    keep: impl Fn(&Task) -> bool,
    scheduled: Vec<Task>,
) -> Vec<Task> {
    let mut merged: Vec<Task> = tasks.iter().filter(|task| keep(task)).cloned().collect();
    let mut seen: std::collections::HashSet<String> =
        merged.iter().map(|task| task.id.clone()).collect();
    for task in scheduled {
        if seen.insert(task.id.clone()) {
            merged.push(task);
        }
    }
    merged
}

/// Apply processed channel updates and direct replacements to a working value map.
pub(crate) fn apply_processed_updates(
    schema: &crate::_internal::state::StateSchema,
    values: &mut serde_json::Map<String, Value>,
    channel_updates: Vec<ChannelUpdate>,
    replacements: Vec<(String, Value)>,
    finish_updates: &mut std::collections::HashMap<String, Value>,
) -> Result<()> {
    let mut immediate = Vec::with_capacity(channel_updates.len());
    for update in channel_updates {
        if schema.is_finish_value(&update.channel) {
            finish_updates.insert(update.channel, update.value);
        } else {
            immediate.push(update);
        }
    }
    crate::_internal::state::apply_updates(schema, values, immediate)?;
    for (channel, value) in replacements {
        schema.resolve(&channel)?;
        values.insert(channel, value);
    }
    Ok(())
}

/// First executed node that requests an `interrupt_after` pause.
pub(crate) fn interrupt_after_node(
    executed: &[String],
    is_after: impl Fn(&str) -> bool,
) -> Option<String> {
    executed.iter().find(|node| is_after(node)).cloned()
}

/// Move finish-value writes into the working values before the terminal checkpoint.
pub(crate) fn apply_finish_updates(
    values: &mut serde_json::Map<String, Value>,
    finish_updates: &mut std::collections::HashMap<String, Value>,
) {
    for (channel, value) in finish_updates.drain() {
        values.insert(channel, value);
    }
}

/// Stream chunk carrying the current channel values.
pub(crate) fn values_chunk(step: usize, values: &serde_json::Map<String, Value>) -> StreamChunk {
    StreamChunk::Values {
        step,
        values: Value::Object(values.clone()),
    }
}

/// Stream chunk reporting which nodes ran and which are scheduled next.
#[allow(clippy::too_many_arguments)]
pub(crate) fn debug_chunk(
    step: usize,
    scheduled: &[crate::_internal::node::Task],
    values: &Value,
    thread_id: Option<&str>,
    namespace: &str,
    parent_checkpoint_id: Option<&str>,
    checkpoint_id: Option<&str>,
    source: &str,
) -> StreamChunk {
    let config = serde_json::json!({
        "configurable": {
            "thread_id": thread_id,
            "checkpoint_ns": namespace,
            "checkpoint_id": checkpoint_id,
        }
    });
    let parent_config = parent_checkpoint_id.map(|parent| {
        serde_json::json!({
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": namespace,
                "checkpoint_id": parent,
            }
        })
    });
    let tasks: Vec<serde_json::Value> = scheduled
        .iter()
        .map(|task| {
            serde_json::json!({
                "id": task.id,
                "name": task.node,
                "state": task.input,
                "interrupts": [],
            })
        })
        .collect();
    let next: Vec<String> = scheduled.iter().map(|task| task.node.clone()).collect();
    // LangGraph reports the checkpoint's *displayed* step, which is one less than the stored
    // counter (its raw-input checkpoint shows `-1`).
    let step = step as i64 - 1;
    StreamChunk::Debug {
        step,
        payload: serde_json::json!({
            "config": config,
            "metadata": {"step": step, "source": source, "parents": {}},
            "values": values,
            "next": next,
            "parent_config": parent_config,
            // LangGraph's `checkpoint` debug payload carries exactly these keys.
            "tasks": tasks,
        }),
    }
}

/// Whether a regular superstep checkpoint should be persisted.
pub(crate) fn should_save_after_step(
    durability: crate::graph::Durability,
    has_interrupt: bool,
) -> bool {
    durability != crate::graph::Durability::Exit || has_interrupt
}

/// Whether the terminal checkpoint should be persisted.
pub(crate) fn should_save_terminal(durability: crate::graph::Durability, has_thread: bool) -> bool {
    durability == crate::graph::Durability::Exit && has_thread
}

/// Interrupt raised by an `interrupt_before` hook and its stream event.
pub(crate) fn interrupt_before_pause(task: &Task) -> (Interrupt, StreamChunk) {
    let mut interrupt = Interrupt::new(task.node.clone(), Value::Null);
    // Static breakpoints pause without raising in LangGraph.
    interrupt.static_pause = true;
    let chunk = StreamChunk::Interrupt {
        node: task.node.clone(),
        id: interrupt.id.clone(),
        value: Value::Null,
        response_schema: interrupt.response_schema.clone(),
        static_pause: true,
    };
    (interrupt, chunk)
}

/// `task_result` stream event for a task that paused on an interrupt.
///
/// Shared by the single-interrupt, multi-interrupt and `interrupt_after` paths so the
/// payload shape cannot drift between them.
pub(crate) fn interrupted_task_chunk(
    step: usize,
    tasks: &[Task],
    interrupt: &Interrupt,
) -> StreamChunk {
    let id = interrupt
        .task_id
        .as_deref()
        .map(str::to_owned)
        .or_else(|| {
            tasks
                .iter()
                .find(|task| task.node == interrupt.node)
                .map(|task| task.id.clone())
        })
        .unwrap_or_else(|| interrupt.node.clone());
    StreamChunk::Task {
        step,
        id,
        node: interrupt.node.clone(),
        input: None,
        result: None,
        error: None,
        started: false,
        interrupts: vec![interrupt.clone()],
        triggers: Vec::new(),
    }
}

/// `task` stream events announcing that a superstep's tasks have started.
pub(crate) fn task_start_chunks(
    step: usize,
    tasks: &[crate::_internal::node::Task],
    values: &Value,
) -> Vec<StreamChunk> {
    tasks
        .iter()
        .map(|task| StreamChunk::Task {
            step,
            id: task.id.clone(),
            node: task.node.clone(),
            // LangGraph reports the state a task receives; a scheduled task without an explicit
            // input (the common case) sees the current channel values.
            input: Some(
                task.input
                    .clone()
                    .map(Value::Object)
                    .unwrap_or_else(|| values.clone()),
            ),
            result: None,
            error: None,
            started: true,
            interrupts: Vec::new(),
            triggers: task.triggers.clone(),
        })
        .collect()
}
