//! Async Python binding helpers (timeouts, snapshot steps, subgraph embedding).

use pyo3::types::PyAny;

use super::*;

/// The native `_progress_counter` function, captured when the module is created.
///
/// The idle wrapper needs a callable, and generated Python code must not import the shim package to
/// find one, so the module stores it here at init time.
static PROGRESS_COUNTER: std::sync::OnceLock<Py<PyAny>> = std::sync::OnceLock::new();

/// Remember the `_progress_counter` callable (called from `#[pymodule]` init).
pub(crate) fn remember_progress_counter(value: Py<PyAny>) {
    let _ = PROGRESS_COUNTER.set(value);
}

fn progress_counter(py: Python<'_>) -> PyResult<Py<PyAny>> {
    PROGRESS_COUNTER
        .get()
        .map(|value| value.clone_ref(py))
        .ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("progress counter is not initialised")
        })
}

/// Wrap an already-created awaitable with the Python idle watchdog.
///
/// `custom()` / `message()` bump the counter from inside the coroutine; polls of the counter reset the
/// timer the same way the async builder's wrapper does for coroutine functions.
pub(crate) fn wrap_awaitable_idle(
    py: Python<'_>,
    awaitable: &Bound<'_, PyAny>,
    seconds: f64,
) -> PyResult<Py<PyAny>> {
    let locals = pyo3::types::PyDict::new(py);
    locals.set_item("target", awaitable)?;
    locals.set_item("seconds", seconds.max(0.001))?;
    locals.set_item("_progress_counter", progress_counter(py)?)?;
    py.run(
        c"async def _idle_wait(target=target, seconds=seconds, _progress_counter=_progress_counter):
    import asyncio
    task = asyncio.ensure_future(target)
    last = _progress_counter()
    while True:
        done, _pending = await asyncio.wait({task}, timeout=seconds)
        if task in done:
            return task.result()
        current = _progress_counter()
        if current == last:
            task.cancel()
            try:
                await task
            except BaseException:
                pass
            raise TimeoutError(f'langgraph-rs idle timeout {seconds}')
        last = current
wrapper = _idle_wait",
        None,
        Some(&locals),
    )?;
    let wrapper = locals.get_item("wrapper")?.ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err("failed to build the idle wrapper")
    })?;
    // `wrapper` is the async function; calling it produces the coroutine to await.
    Ok(wrapper.call0()?.unbind())
}

/// Wrap a coroutine so it fails when it stops reporting progress for `seconds`.
///
/// Python coroutines run on a private loop, so the executor's idle watchdog cannot poll them;
/// this wrapper polls the engine's progress counter on that loop instead. A marker in the raised
/// message tells the caller which kind of timeout fired.
pub(crate) fn wrap_async_idle(
    py: Python<'_>,
    function: Py<PyAny>,
    seconds: f64,
) -> PyResult<Py<PyAny>> {
    let locals = pyo3::types::PyDict::new(py);
    locals.set_item("fn", function.bind(py))?;
    locals.set_item("seconds", seconds.max(0.001))?;
    // The counter is handed in as a default argument: generated code must not import the shim.
    locals.set_item("_progress_counter", progress_counter(py)?)?;
    py.run(
        c"async def _idle_wrapper(state, fn=fn, seconds=seconds, _progress_counter=_progress_counter):
    import asyncio
    task = asyncio.ensure_future(fn(state))
    last = _progress_counter()
    while True:
        done, _pending = await asyncio.wait({task}, timeout=seconds)
        if task in done:
            return task.result()
        current = _progress_counter()
        if current == last:
            task.cancel()
            try:
                await task
            except BaseException:
                pass
            raise TimeoutError(f'langgraph-rs idle timeout {seconds}')
        last = current
wrapper = _idle_wrapper",
        None,
        Some(&locals),
    )?;
    locals
        .get_item("wrapper")?
        .map(|value| value.unbind())
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("idle wrapper missing"))
}

pub(crate) fn wrap_async_timeout(
    py: Python<'_>,
    function: Py<PyAny>,
    seconds: f64,
) -> PyResult<Py<PyAny>> {
    let locals = pyo3::types::PyDict::new(py);
    locals.set_item("fn", function.bind(py))?;
    locals.set_item("seconds", seconds.max(0.0))?;
    py.run(
        c"async def _timeout_wrapper(state, fn=fn, seconds=seconds):
    import asyncio
    return await asyncio.wait_for(fn(state), seconds)
wrapper = _timeout_wrapper",
        None,
        Some(&locals),
    )?;
    locals
        .get_item("wrapper")?
        .map(|value| value.unbind())
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("timeout wrapper missing"))
}

thread_local! {
    /// One asyncio loop per OS thread. Creating a loop costs ~1 ms, far more than
    /// running a node coroutine, so the loop outlives individual node calls.
    static NODE_LOOP: std::cell::RefCell<Option<Py<PyAny>>> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn run_timed_awaitable<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    NODE_LOOP.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            let asyncio = py.import("asyncio")?;
            let loop_object = asyncio.getattr("new_event_loop")?.call0()?;
            asyncio.getattr("set_event_loop")?.call1((&loop_object,))?;
            *slot = Some(loop_object.unbind());
        }
        let loop_object = slot.as_ref().expect("loop installed above").bind(py);
        // On the async builder this runs inside a tokio worker, and `run_until_complete` parks
        // that worker for the whole node. `block_in_place` tells tokio to hand the worker's queue
        // to another thread, so chunks produced by earlier supersteps still reach a consumer while
        // this node is running.
        let result = if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| loop_object.call_method1("run_until_complete", (value,)))
        } else {
            loop_object.call_method1("run_until_complete", (value,))
        };
        // A task the node scheduled with `asyncio.create_task` is still sitting on this loop: give
        // it a few turns so work that is already schedulable finishes, and report the rest instead
        // of letting it disappear. Best effort — a settle failure must not mask the node's result.
        if let Ok(module) = py.import("langgraph_rs.graph._node_loop")
            && let Ok(settle) = module.getattr("settle")
        {
            let _ = settle.call1((loop_object,));
        }
        result
    })
}

/// Attach child subgraph snapshots to the root snapshot (task-id aware).
pub(crate) fn embed_subgraph_states(
    py: Python<'_>,
    root: &crate::StateSnapshot<JsonState>,
    subgraphs: &[crate::StateSnapshot<JsonState>],
) -> PyResult<Py<PyAny>> {
    crate::adapters::python::graph::embed_subgraph_states(py, root, subgraphs)
}

/// Async counterpart of [`super::graph_support::static_pause_values`]: a static
/// `interrupt_before`/`interrupt_after` pause returns the current state instead of raising.
pub(crate) fn static_pause_values(
    py: Python<'_>,
    graph: &crate::adapters::tokio_runtime::AsyncCompiledGraph<crate::JsonState>,
    thread: Option<&str>,
    namespace: Option<&str>,
    error: &crate::Error,
    lifecycle: Option<&crate::_internal::lifecycle::LifecycleSink>,
) -> PyResult<Option<Py<PyAny>>> {
    let crate::Error::Interrupt(interrupt) = error else {
        return Ok(None);
    };
    let snapshot = match thread {
        Some(thread) => match namespace {
            Some(namespace) => graph.get_state_in(thread, namespace),
            None => graph.get_state(thread),
        }
        .map_err(|error| pyo3::exceptions::PyRuntimeError::new_err(error.to_string()))?,
        None => None,
    };
    match snapshot {
        Some(snapshot) => {
            let values = crate::adapters::python::convert::json_state_to_py(py, &snapshot.values)?;
            if !interrupt.static_pause {
                crate::adapters::python::graph_pause::attach_interrupts(
                    py,
                    values.bind(py),
                    std::slice::from_ref(interrupt),
                )?;
            }
            crate::adapters::python::graph_pause::record_interrupt(
                lifecycle,
                if interrupt.static_pause {
                    "interrupt_before"
                } else {
                    "pending"
                },
                &snapshot.checkpoint_id,
                namespace.unwrap_or(""),
                &snapshot.interrupts,
            );
            Ok(Some(values))
        }
        None => match &interrupt.values {
            Some(values) => {
                let values = crate::adapters::python::convert::json_state_to_py(
                    py,
                    &crate::JsonState(values.clone()),
                )?;
                if !interrupt.static_pause {
                    crate::adapters::python::graph_pause::attach_interrupts(
                        py,
                        values.bind(py),
                        std::slice::from_ref(interrupt),
                    )?;
                }
                Ok(Some(values))
            }
            None => Ok(Some(py.None())),
        },
    }
}

/// Wrap a **synchronous** result as an awaitable.
///
/// `pyo3_async_runtimes::tokio::future_into_py` schedules a Tokio task and wakes the asyncio
/// loop for every call (~0.3 ms), which dwarfs reading a checkpoint out of memory. State
/// reads are synchronous in this engine, so evaluate them eagerly and hand back an
/// already-resolved ``asyncio.Future``; fall back to a Tokio future when no loop is running.
pub(crate) fn immediate_awaitable<'py, F>(py: Python<'py>, work: F) -> PyResult<Bound<'py, PyAny>>
where
    F: FnOnce() -> PyResult<Option<Py<PyAny>>>,
{
    let value = match work()? {
        Some(value) => value,
        None => py.None(),
    };
    match py
        .import("asyncio")
        .and_then(|asyncio| asyncio.call_method0("get_running_loop"))
    {
        Ok(loop_object) => {
            let future = loop_object.call_method0("create_future")?;
            future.call_method1("set_result", (value,))?;
            Ok(future)
        }
        Err(_) => pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(value) }),
    }
}
