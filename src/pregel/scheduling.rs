//! Scheduling of the superstep that follows a completed one.
//!
//! The helpers are generic over closures instead of the compiled graph so both the
//! synchronous kernel executor and the async runtime adapter share one implementation.

use std::collections::HashSet;

use crate::_internal::error::{Error, Result};
use crate::_internal::node::{ConditionalEdge, Send, Task};
use crate::_internal::state::State;
use crate::{END, START};

/// Destinations and dynamic Send tasks produced after a superstep.
pub(crate) type NextTargets = (Vec<String>, Vec<(String, Send)>);

/// Collect the outgoing destinations of the nodes executed in a superstep.
///
/// A node that used an explicit `goto` contributes only its goto targets; every other
/// node contributes its static edges followed by its conditional edges, evaluated
/// against the already merged state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_next_nodes<'a, S: State>(
    state: &S,
    executed: &[String],
    goto_nodes: &HashSet<String>,
    goto_targets: &[(String, String)],
    edges_of: impl Fn(&str) -> Option<&'a [String]>,
    conditional_of: impl Fn(&str) -> Option<&'a [ConditionalEdge<S>]>,
    node_exists: impl Fn(&str) -> bool,
    destinations_of: impl Fn(&str) -> Option<&'a [String]>,
) -> Result<NextTargets> {
    let mut next_nodes: Vec<String> = Vec::new();
    let mut router_sends: Vec<(String, Send)> = Vec::new();

    for node in executed {
        if goto_nodes.contains(node) {
            continue;
        }
        if let Some(targets) = edges_of(node) {
            for target in targets {
                check_target(node, target, &node_exists, &destinations_of)?;
                next_nodes.push(target.clone());
            }
        }
        if let Some(edges) = conditional_of(node) {
            for edge in edges {
                let (targets, sends) = edge.resolve(state, node)?;
                for target in targets {
                    check_target(node, &target, &node_exists, &destinations_of)?;
                    next_nodes.push(target);
                }
                router_sends.extend(sends.into_iter().map(|send| (node.clone(), send)));
            }
        }
    }

    for (target, source) in goto_targets {
        if target == END {
            continue;
        }
        check_target(source, target, &node_exists, &destinations_of)?;
        next_nodes.push(target.clone());
    }

    Ok((next_nodes, router_sends))
}

/// Convert a router [`Send`] into a task, validating its target and arg.
pub(crate) fn send_task(_source: &str, send: Send) -> Result<Task> {
    let timeout_millis = send.timeout_millis;
    let (input, raw_input) = match send.arg {
        None | Some(serde_json::Value::Null) => (None, None),
        Some(serde_json::Value::Object(map)) => (Some(map), None),
        Some(other) => (None, Some(other)),
    };
    let mut task = match input {
        Some(input) => Task::with_input(send.node, input),
        None => Task::new(send.node),
    };
    task.raw_input = raw_input;
    task.push = true;
    task.timeout_millis = timeout_millis;
    Ok(task)
}

/// Fill each task's triggers for `stream_mode="tasks"` payloads.
///
/// Static edges give exact triggers; conditional/`Send` targets fall back to the last
/// executed node (LangGraph records the triggering task's channel writes there).
pub(crate) fn fill_triggers<'a>(
    tasks: &mut [Task],
    executed: &[String],
    edges_of: impl Fn(&str) -> Option<&'a [String]>,
    sources_of: impl Fn(&str) -> Vec<String>,
) {
    // LangGraph names the *trigger channel* that scheduled a task, not the node that ran:
    // `branch:to:<node>` for static and conditional edges, `join:<sources>:<node>` for a
    // multi-source edge, `__pregel_push` for `Send` fan-out.
    for task in tasks.iter_mut() {
        if !task.triggers.is_empty() {
            continue;
        }
        if task.push {
            task.triggers.push("__pregel_push".to_string());
        } else {
            let mut sources: Vec<String> = sources_of(&task.node);
            if sources.len() <= 1 {
                // Fall back to the executed edge for conditional routes, where the target
                // may not have a static incoming edge.
                sources = executed
                    .iter()
                    .filter(|source| {
                        edges_of(source)
                            .is_some_and(|edges| edges.iter().any(|edge| edge == &task.node))
                    })
                    .cloned()
                    .collect();
            }
            sources.dedup();
            if sources.len() > 1 {
                task.triggers
                    .push(format!("join:{}:{}", sources.join("+"), task.node));
            } else {
                task.triggers.push(format!("branch:to:{}", task.node));
            }
        }
    }
}

/// Drop `END`/`START` markers and de-duplicate node names, preserving first-seen order.
pub(crate) fn dedupe(nodes: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut scheduled = Vec::new();
    for node in nodes {
        if node == END || node == START {
            continue;
        }
        if seen.insert(node.clone()) {
            scheduled.push(node);
        }
    }
    scheduled
}

fn check_target<'a>(
    source: &str,
    target: &str,
    node_exists: impl Fn(&str) -> bool,
    destinations_of: impl Fn(&str) -> Option<&'a [String]>,
) -> Result<bool> {
    if target == END {
        return Ok(true);
    }
    if target == START {
        return Err(Error::routing(
            source,
            format!("`{START}` is not a valid destination"),
        ));
    }
    if !node_exists(target) {
        // LangGraph warns and drops the route instead of failing the run.
        warn_unknown_destination(source, target);
        return Ok(false);
    }
    if let Some(allowed) = destinations_of(source) {
        if !allowed.iter().any(|node| node == target) {
            return Err(Error::routing(
                source,
                format!("`{target}` is not a declared destination"),
            ));
        }
    }
    Ok(true)
}

/// Warn about a route to a node that does not exist, once per `(source, target)`.
///
/// LangGraph logs a warning and drops the route instead of failing the run, so the run continues and
/// the caller sees the warning on stderr rather than an exception.
pub(crate) fn warn_unknown_destination(source: &str, target: &str) {
    static WARNED: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
        std::sync::Mutex::new(None);
    if std::env::var("LANGGRAPH_RS_QUIET").is_ok() {
        return;
    }
    let key = format!("{source}->{target}");
    let mut slot = WARNED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let seen = slot.get_or_insert_with(std::collections::HashSet::new);
    if !seen.insert(key) {
        return;
    }
    if source.is_empty() {
        eprintln!("langgraph_rs: dropped a route to unknown node `{target}` (as LangGraph does)");
    } else {
        eprintln!(
            "langgraph_rs: node `{source}` routed to unknown node `{target}`; ignoring it (as LangGraph does)"
        );
    }
}

/// Turn resolved edge targets and router Sends into the next superstep's tasks.
///
/// `next_tasks` already contains error-handler tasks from the completed superstep;
/// those nodes are not scheduled again through a regular edge. Deferred targets are
/// held until a superstep has no regular work left.
#[allow(clippy::too_many_arguments)]
pub(crate) fn schedule_next_tasks<'a>(
    next_nodes: Vec<String>,
    router_sends: Vec<(String, Send)>,
    mut next_tasks: Vec<Task>,
    node_exists: impl Fn(&str) -> bool,
    destinations_of: impl Fn(&str) -> Option<&'a [String]>,
    is_deferred: impl Fn(&str) -> bool,
    pending_deferred: &mut Vec<Task>,
    promote_deferred: bool,
) -> Result<Vec<Task>> {
    let handler_nodes: HashSet<String> = next_tasks
        .iter()
        .filter(|task| task.error.is_some())
        .map(|task| task.node.clone())
        .collect();
    for node in dedupe(next_nodes) {
        if handler_nodes.contains(&node) {
            continue;
        }
        // A route to a node that does not exist is dropped with a warning (LangGraph behaviour).
        if !node_exists(&node) {
            warn_unknown_destination("", &node);
            continue;
        }
        next_tasks.push(Task::new(node));
    }
    for (index, (source, send)) in router_sends.into_iter().enumerate() {
        let mut task = send_task(&source, send)?;
        task.push_index = Some(index);
        if !node_exists(&task.node) {
            warn_unknown_destination(&source, &task.node);
            continue;
        }
        if let Some(allowed) = destinations_of(&source) {
            if !allowed.iter().any(|node| node == &task.node) {
                return Err(Error::routing(
                    &source,
                    format!("`{}` is not a declared destination", task.node),
                ));
            }
        }
        next_tasks.push(task);
    }

    let (deferred_tasks, regular_tasks): (Vec<Task>, Vec<Task>) = next_tasks
        .into_iter()
        .partition(|task| is_deferred(&task.node));
    for task in deferred_tasks {
        // A deferred node joined from several static edges is one pending task, not one per
        // incoming edge. `Send` fan-out keeps every pushed task because each has its own arg.
        if task.push
            || !pending_deferred
                .iter()
                .any(|pending| pending.node == task.node)
        {
            pending_deferred.push(task);
        }
    }
    Ok(
        if promote_deferred && regular_tasks.is_empty() && !pending_deferred.is_empty() {
            std::mem::take(pending_deferred)
        } else {
            regular_tasks
        },
    )
}

/// Tasks created by a graph's entry point.
pub(crate) fn entry_tasks<S: State>(
    entry: &crate::graph::Entry<S>,
    state: &S,
) -> Result<Vec<Task>> {
    match entry {
        crate::graph::Entry::Static(nodes) => Ok(nodes
            .iter()
            .filter(|node| node.as_str() != END)
            .map(Task::new)
            .collect()),
        crate::graph::Entry::Conditional(edge) => {
            let (targets, sends) = edge.resolve(state, START)?;
            let mut tasks: Vec<Task> = targets
                .into_iter()
                .filter(|node| node != END)
                .map(Task::new)
                .collect();
            for (index, send) in sends.into_iter().enumerate() {
                let mut task = send_task(START, send)?;
                task.push_index = Some(index);
                tasks.push(task);
            }
            Ok(tasks)
        }
    }
}

/// Rewrite task ids with LangGraph's v4 scheme so cross-engine ids line up.
pub(crate) fn assign_v4_ids(
    tasks: &mut [crate::_internal::node::Task],
    parent_checkpoint_id: Option<&str>,
    namespace: &str,
    step: usize,
) {
    let Some(parent) = parent_checkpoint_id else {
        return;
    };
    // `Send` tasks keep the index they were first given: a pause prunes the task list, and
    // renumbering would change ids that clients already hold.
    let mut used: std::collections::HashSet<usize> =
        tasks.iter().filter_map(|task| task.push_index).collect();
    let mut next_free = 0usize;
    for task in tasks.iter_mut() {
        let push_index = if task.push {
            let index = task.push_index.unwrap_or_else(|| {
                while used.contains(&next_free) {
                    next_free += 1;
                }
                used.insert(next_free);
                next_free
            });
            task.push_index = Some(index);
            Some(index)
        } else {
            None
        };
        let node_ns = if namespace.is_empty() {
            task.node.clone()
        } else {
            format!("{namespace}|{}", task.node)
        };
        if let Some(id) =
            crate::checkpoint::v4_task_id(parent, &node_ns, &task.node, step, push_index)
        {
            task.id = id;
        }
    }
}
