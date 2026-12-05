# Architecture

<p class="subtitle">Module map, the super-step algorithm and the checkpoint model.</p>

How `langgraph-rs` executes a graph: modules, the superstep loop, channel merging,
scheduling, checkpoints, interrupts and streaming. It describes the code in `src/` (crate
version 0.2.0) for contributors who need to reason about execution semantics.

## Module map

| Path | Responsibility |
| --- | --- |
| `src/lib.rs` | Facade: module declarations and public re-exports; defines the `START` / `END` sentinels |
| `src/_internal/` | The kernel: depends on no adapter |
| ├ `state.rs` | `State` / `JsonState`, `StateSchema`, `apply_updates` — **the only** place a write becomes a value |
| ├ `node.rs` | `NodeFn`, `NodeOutput` (writes / `goto` / `Send`), `Route`, `Task` |
| ├ `error.rs`, `retry.rs`, `timeout.rs`, `usage.rs`, `stream.rs` | errors, retry policy, timeouts, consumption records, stream chunks |
| ├ `ports.rs` | the ports: `Checkpointer`, `AsyncCheckpointer`, `Store`, `TraceSink`, … |
| ├ `plugin.rs` | microkernel registry: `Kernel` / `KernelBuilder` / `Plugin` / `ChannelFactory` |
| └ `cache.rs`, `command.rs`, `interop.rs`, `lifecycle.rs` | node caching, `Command`, LangGraph checkpoint interop, lifecycle events |
| `src/channels.rs` | `Channel` (`LastValue` / `Topic` / `Reducer`) and `reducers::{append, add, messages}` |
| `src/graph/` | `StateGraph` builder, `CompiledGraph`, compile/run options, snapshots, threads, Mermaid |
| `src/pregel/` | the only superstep loop: `run_loop.rs`, `fresh.rs` (opening checkpoints), `checkpointing.rs`, `scheduling.rs`, `superstep.rs`, `pause.rs`, `backend.rs` |
| `src/runtime/` | thread/task-local run context: `interrupt`, `custom`, `current_node`, `control`, managed values |
| `src/adapters/` | port implementations: `memory`, `sqlite`, `redis`, `postgres`, `tokio_runtime` (`async`), `python` (PyO3) |
| `src/functional.rs`, `prebuilt.rs`, `managed.rs`, `store.rs`, `config.rs` | functional API, `ToolNode` / `create_react_agent`, managed values, `BaseStore`, config helpers |

Dependencies point inward: `adapters → kernel`. The kernel only knows the traits in `ports.rs` and never
references a concrete adapter; `lib.rs` is a pure re-export facade.

## Microkernel and hexagonal architecture

- **Hexagonal core.** `kernel` is domain logic; `adapters` is infrastructure. Ports
  (`kernel::ports::Checkpointer`, `TraceSink`) are the seam. `InMemorySaver`
  (`adapters::memory`) and the PyO3 module (`adapters::python`) implement ports or translate
  into the domain.
- **Microkernel composition.** `Kernel` holds named `ChannelFactory`s and `Arc<dyn TraceSink>`
  adapters. `Kernel::builtin()` installs `BuiltinChannels` (`last_value`, `topic`, `append`,
  `add`, `messages`); `Kernel::builder().with_plugin(..)` composes downstream plugins.
  `Kernel::schema([(name, spec)])` turns plugin names into a `StateSchema`, so graph definitions
  refer to capabilities by name rather than constructor.
- **Compilation injects the kernel.** `CompileOptions::with_kernel(kernel)` copies the trace
  sinks into the compiled graph; the executor calls every sink per node execution. The Python
  bindings build their schema through the same built-in kernel, so both APIs resolve the same
  plugin names.
- **Extension rules.** To add a policy, implement `Plugin` and register a factory; to add
  persistence or tracing, implement the port and attach the adapter via `CompileOptions` or
  `Kernel::builder().with_trace_sink(..)`. No kernel file needs to change.

## How the layers depend on each other

Dependencies point inward: the adapters know the kernel, and the kernel knows only its ports.

```mermaid
flowchart TB
    subgraph outer["Public surface"]
        lib["lib.rs<br/>re-exports"]
        builder["graph/<br/>builder, compiled graph"]
        pregel["pregel/<br/>the superstep loop"]
    end
    subgraph kernel["_internal, the kernel"]
        state_rs["state.rs<br/>apply_updates"]
        ports["ports.rs<br/>Checkpointer, Store, TraceSink"]
    end
    subgraph adapters["adapters/"]
        memory["memory"]
        sqlite["sqlite"]
        redis["redis"]
        postgres["postgres"]
        python["python, PyO3"]
    end
    lib --> builder
    builder --> pregel
    pregel --> state_rs
    pregel --> ports
    memory --> ports
    sqlite --> ports
    redis --> ports
    postgres --> ports
    python --> builder
```
## The superstep algorithm

As implemented in `executor::pregel::run_loop`:

1. **Validate and compile.** `StateGraph::validate` rejects an empty graph, duplicate node
   registrations, reserved names, a missing or duplicated entry point, edges or path-map
   targets that are not nodes; `compile_with` also rejects interrupt hooks naming unknown
   nodes.
2. **Resolve the budget.** `config.recursion_limit` overrides the compiled limit, which
   defaults to `DEFAULT_RECURSION_LIMIT = 10007` (LangGraph's default; `LANGGRAPH_DEFAULT_RECURSION_LIMIT`
   overrides it). A `thread_id` without a checkpointer fails
   with `MissingCheckpointer` before any work.
3. **Seed `(values, state, tasks, step)`.** `Values` serializes the typed input and builds
   entry tasks, filtering `END`. `Updates` starts from an empty channel map, applies the
   patch via `apply_updates` (node `"<input>"`) and deserializes. `Resume` loads the
   requested or latest checkpoint, keeps its id as parent, copies `paused_before` into a
   one-shot `skip_interrupt_before` flag, applies an optional patch (node `"<resume>"`),
   sets `tasks = checkpoint.next` and stamps each task with the resume value.
4. **Short circuit.** No tasks returns the state immediately — also why `continue_thread`
   on a finished thread is a no-op returning the final state.
5. **Root checkpoints.** A fresh run bound to a thread writes two checkpoints: a step-0
   `source="input"` checkpoint whose `next` is the pseudo task `[START]` and whose
   `parent_id` is the thread's previous latest checkpoint, then a step-1 `source="loop"`
   checkpoint holding the entry tasks. History therefore starts before the first node runs.
6. **Budget check.** `iteration >= budget` fails with `Error::RecursionLimit(budget)`. The
   counter measures supersteps, not node executions: a ten-node fan-out costs one.
7. **`interrupt_before` gate.** Unless skipped, the first hooked task pauses the run:
   checkpoint with `interrupted = true`, `paused_before = true`, emit an `Interrupt` chunk
   with a `null` payload and return `Error::Interrupt`.
8. **Run the superstep.** One task runs inline; two or more run on `std::thread::scope`
   handles joined in task order. `run_task` picks the node, chooses `task.input` (for
   `Send`) or a clone of the state, installs `TaskContext { node, resume_value, error }`,
   measures the wall-clock duration and calls the node. Node errors are retried according to
   the node's `RetryPolicy` (interrupts are never retried). A permanent failure becomes a
   `NodeFailure { node, message, attempts }`; if the graph has an `add_error_edge` handler the
   failure is queued as a handler task (visible through `last_error()`), otherwise the run
   aborts with `Error::Node`.
9. **Record usage.** Each result's `record_usage` / `record_tokens` calls and any
   `NodeOutput::with_usage` value are merged into one `Usage`; a `NodeExecution` (node, step,
   duration, usage) is appended to the run's `RunReport` and emitted as
   `StreamChunk::Usage`.
10. **Merge.** Results are folded in task order: `Updates` chunks per node, then
   `apply_updates` groups writes by channel and applies each policy. A merge error
   (`ConcurrentUpdate`, `UnknownChannel`, reducer failure) aborts before committing
   anything. Values are re-deserialized into `S` and a `Values` chunk is emitted.
11. **Schedule.** For each executed node that did not call `goto`, static edges are added,
    then conditional edges evaluated against the merged state; `goto` targets follow.
    `END`/`START` are dropped and names de-duplicated preserving first-seen order. `Send`
    tasks were queued in step 9 and bypass de-duplication.
12. **`interrupt_after` gate.** `step` increments, then the checkpoint is written with
    `interrupted = true` and `next = next_tasks`; the `Interrupt` chunk and error follow, so
    `continue_thread` resumes with the work after the paused node.
13. **Loop or finish.** Empty `next_tasks` returns the final typed state; otherwise they
    become the next iteration's `tasks`.

If a node raises an interrupt, the checkpoint holds the *pre-superstep* values and only the
interrupted tasks (`next`); successful siblings keep their writes as pending writes plus their
routing seeds (`deferred_routes`) and `goto`/`Send` targets (`resume_tasks`). A resume replays
the interrupted tasks, the stored writes and the stored routes — siblings never run twice (see
"Interrupt and resume flow").

## Channel merging

`apply_updates` (`src/_internal/state.rs`) is the only place values change:

1. Writes are grouped into an `IndexMap<channel, (values, nodes)>` in result order. Since
   results are joined in task order, grouping and error messages are deterministic despite
   parallel execution.
2. Each channel is resolved through the schema: strict schemas reject undeclared channels
   with `Error::UnknownChannel`; `StateSchema::dynamic` (`JsonState`) treats them as
   last-value channels.
3. `LastValue` fails with `Error::ConcurrentUpdate { channel, nodes }` when a superstep
   wrote it more than once; otherwise the single write is kept.
4. `Topic` requires the current value to be absent, `null` or an array, and extends it with
   every write.
5. `Reducer` initializes from the first write when no value exists (`skip = 1`) and folds
   the rest left-to-right, mirroring LangGraph's `BinaryOperatorAggregate`. A reducer error
   aborts the merge.

A named barrier keeps the writer names it has seen and opens only when every expected name
arrived. `NamedBarrierValueAfterFinish` keeps a separate `finished` flag: the terminal superstep
calls its finish pass, and only then does the channel become available (the final snapshot shows
`None`). Static multi-source edges name their task trigger `join:<sources>:<target>`.

**Why `LastValue` rejects concurrent writes.** Last-write-wins is order-dependent, and in a
parallel superstep "last" is decided by thread scheduling — a silent winner would make results
nondeterministic. Rejecting the write turns the ambiguity into a deterministic error naming the
offending nodes and pointing at the fix (declare a reducer). It also protects the checkpoint
contract: a checkpoint must represent one unambiguous state because it is replayed on resume.
Reducers must be pure and order-insensitive (append, additive merge, merge-by-id); reducers
sensitive to arrival order inherit task order and are stable only as long as the graph is.

## Scheduling and de-duplication

- Work is collected per *executed node name*, not per task. If three `Send` workers all have
  an edge to `finish`, it is collected three times and de-duplicated by a `HashSet` cursor,
  so it runs once per superstep (`parallel_fan_out_runs_nodes_and_joins_once` pins this).
- De-duplication is by node name only: distinct edges collapse, but two `Send` tasks to the
  same node do not, because each carries its own `arg`.
- A node reached by both a static edge and a `Send` runs twice in the same superstep (once
  with the state, once with the override); if both write a `LastValue` channel that is a
  `ConcurrentUpdate`.
- `NodeOutput::goto` is an override, not an addition: a node that returned a target has its
  static *and* conditional edges skipped for that step (`explicit_goto_overrides_static_edges`).
- Routers run after the merge, so they see post-superstep state, once per executed source node.

## `Send` fan-out

`Send { node, arg }` is produced by `NodeOutput::send` during a node. The executor validates the
target node and that `arg` is `null` or a JSON object (`Error::Routing` otherwise), then queues
`Task { node, input }` for the *next* superstep. `run_task` deserializes `task.input` into `S`
and passes it instead of the graph state, giving each map task its own input. Tasks run
concurrently and merge through normal channels, so the reduce channel must be a reducer. Queued
tasks are persisted in the checkpoint's `next` list, so an interrupt during a map/reduce step is
resumable.

## Checkpoint lifecycle and data model

A checkpoint is written only when both a `thread_id` and a checkpointer exist:

| Moment | `step` | `interrupted` | `paused_before` | `next` |
| --- | --- | --- | --- | --- |
| fresh run start, before any node | 0 | false | false | `[START]` (then step 1 holds the entry tasks) |
| `interrupt_before` pause | current | true | true | task list including the paused node |
| node called `interrupt()` (single) | current (pre-merge values) | true | false | interrupted tasks only; siblings' routes live in `deferred_routes`/`resume_tasks` |
| after a completed superstep | current + 1 | false | false | next scheduled tasks |
| `interrupt_after` pause | current + 1 | true | false | tasks following the paused node |

Fields: `id` (UUID-shaped hex: millis + sequence + step + hash, so LangGraph can read it as
`bytes.fromhex(id.replace("-", ""))`), `thread_id`, `step` (internal superstep counter, one
above LangGraph's `metadata.step`), `values` (all channels as one JSON object), `next`
(`Vec<Task>` with `node`, optional `input`, optional `resume`), `interrupted`, `paused_before`,
`parent_id` (previous checkpoint, forming the history chain) and `created_at_millis`. A pause
also carries `deferred_routes` (routing seeds of completed siblings), `resume_tasks` (their `goto`/`Send` targets), `completed_tasks` (what `get_state().tasks` reports) and `goto_sources` (siblings whose static edges must not be re-derived on replay).

`DeltaChannel` values are the exception to `values` being a complete map. A checkpoint that is not
due for a snapshot omits the channel and records the step's batch in `delta_writes`; a snapshot
checkpoint stores `{"__langgraph_rs_delta_snapshot__": value}` internally and serializes it as
LangGraph's `_DeltaSnapshot` MessagePack ext type 7. `counters_since_delta_snapshot`
records `[updates, supersteps]` until the next snapshot. Readers rebuild the channel from the newest
snapshot plus the `delta_writes` of every later checkpoint, so `get_state`, `get_state_history`,
resume and the streamed `values` chunk all see the materialized value. SQLite and custom Python
savers also publish each delta batch as LangGraph write rows, so a LangGraph reader can replay a
non-snapshot checkpoint written here. The raw-input checkpoint stores the submitted value directly
instead of folding it through the reducer.

`InMemorySaver` storage is pluggable: `CheckpointStorage` / `CheckpointStorageFactory` define the
container, `InMemorySaver::with_storage_factory` builds one, and Python `InMemorySaver(factory=...)`
adapts a custom `defaultdict`-style factory to a Python mapping holding JSON payloads.


`InMemorySaver` keeps `Mutex<HashMap<thread_id, Vec<Checkpoint>>>` in insertion order: `latest`
returns the last element, `history` the reversed list (newest first), and a poisoned lock is
recovered with `into_inner`. `get_state` maps the latest checkpoint to `StateSnapshot<S>` (typed
values, `next` node names, `step`, `interrupted`, `created_at_millis`); `get_state_history` maps
the chain.

`InMemorySaver::new()` keeps structured checkpoints and skips serialization.
`InMemorySaver::with_serializer(Arc<dyn CheckpointSerializer>)` stores `(type, bytes)` instead,
encoding on `put` and decoding on every read/history call. The Python adapter maps this to
`InMemorySaver(serde=...)` by calling the serializer's `dumps_typed` / `loads_typed`; a serializer
that does not implement both methods is rejected with `TypeError`. The native `SqliteSaver` takes
the same port (`open_with_serializer` / `SqliteSaver(path, serde=...)`): it stores the serializer
type tag plus hex-encoded bytes in the `encoding` / `payload` columns and falls back to the legacy
JSON payload when no serializer is configured. `PostgresSaver` uses the same `encoding` / `payload`
columns; `RedisSaver` stores a `__langgraph_rs_encoding__:<type>:<hex>` value for custom encodings
and keeps plain JSON for the default path.

## Interrupt and resume flow

1. A node calls `interrupt(payload)`. `context::interrupt` inspects the thread-local
   `TaskContext`: a pending resume value is taken and returned (`resume_consumed = true`),
   otherwise it returns `Err(Error::Interrupt(Interrupt { node, value: payload }))`.
2. `run_task` keeps the interrupt variant, re-tagged with the executing node. The executor
   writes a checkpoint from the values *before* this superstep's merge with
   `interrupted = true`, emits `StreamChunk::Interrupt`, and returns the error.
3. The caller inspects `error.interrupt()` / `Error::is_interrupt()`, or calls `get_state`
   and sees `interrupted == true` with `next == [interrupted node]`.
4. `resume`, `resume_with_updates` or `resume_from` loads the checkpoint, applies any patch
   through the channels, stamps `resume` onto every pending task and re-enters the loop at
   the checkpoint's `step`.
5. **The interrupted node runs again from the top.** At the same `interrupt()` call the
   installed context returns the resume value instead of pausing. Everything the node did
   before that call therefore happens twice.
6. Execution continues normally from the node's writes.

**Sibling writes and routes.** A single interrupt checkpoint keeps the interrupted tasks plus
the static/conditional routing seeds of successful siblings, and stores the siblings' writes as
pending writes. On resume the interrupted nodes re-run, the pending writes are replayed, and
the sibling routes become the next tasks; siblings themselves are not executed again. With
multiple pending interrupts the successful siblings' values are merged immediately and only
the interrupted tasks are kept.

**`paused_before`.** An `interrupt_before` pause checkpoints the pending tasks with
`paused_before = true`; on resume the flag becomes `skip_interrupt_before`, suppresses the hook
for exactly one iteration and is cleared, so the node finally runs instead of pausing forever.
An `interrupt_after` pause needs no flag: its checkpoint already holds the post-superstep values
and the following tasks, so `continue_thread` runs them. Hook payloads are `Value::Null`;
only `interrupt()` carries a question. `continue_thread` passes no resume value, so using it on
a thread paused by `interrupt()` re-raises the interrupt.

## Streaming

`StreamChunk` is produced synchronously by the executor into a `FnMut(StreamChunk)` sink on
the calling thread:

| Variant | When | Payload |
| --- | --- | --- |
| `Usage { execution }` | per node, before its writes are merged | `NodeExecution` (node, step, duration, usage) |
| `Updates { step, node, update }` | per node that wrote channels, in task order | `{channel: write}` |
| `Custom { node, value }` | per `custom()` / `push_custom()`, when results are folded | arbitrary JSON |
| `Values { step, values }` | once per superstep, after the merge | full state object |
| `Checkpoint { checkpoint_id }` | every persisted checkpoint | id |
| `Interrupt { node, value }` | before returning `Error::Interrupt` | payload, `null` for hooks |

Ordering in a superstep is: per-node `Usage`/`Custom`/`Updates` (task order) → `Values` →
`Checkpoint` → optional `Interrupt`. `interrupt_before` yields `Checkpoint` then `Interrupt` with no
updates. `stream` collects chunks; `stream_with` returns the final state but returns `Err` on
interrupt *after* delivering the chunks (`stream_with_keeps_chunks_when_the_graph_interrupts`).
A `custom()` call before a node interrupts is lost: the failed task's result is discarded.

## Consumption tracking

Every node execution produces a `NodeExecution { node, step, duration_millis, usage }`:

- **Automatic duration.** `superstep::run_task` measures the wall-clock time around the node
  call, so timing works even when a node reports nothing.
- **Reported usage.** Inside a node, `record_usage(usage)` / `record_tokens(input, output)`
  push records into the thread-local `TaskContext`; `NodeOutput::with_usage` attaches one to the
  return value. All records of one execution are summed by `Usage::merge` (tokens and cost add,
  model is the first non-empty one, metadata keys merge).
- **Aggregation.** `RunReport` keeps executions in run order and offers `usage_by_node()`
  (`BTreeMap<node, Usage>`), `total_usage()`, `total_tokens()` and `total_cost_usd()`.
  `RunOutcome` pairs the final state with the report, returned by `CompiledGraph::run` /
  `run_updates`; `invoke` discards the report to keep its state-only signature.
- **Live streaming.** `StreamChunk::Usage` is emitted per node before its writes merge, so a
  frontend can show consumption while the graph runs. The report is not persisted in
  checkpoints, so a resumed run reports only the nodes it executes.

The Python bindings expose the same machinery through `__usage__` return keys and
`compiled.run(...)["report"]`.

## Python bindings

Enabled with the `python` feature (`pyo3`, `extension-module`). The bindings are a thin
translation layer over the Rust engine:

- **State.** Python uses `JsonState`: dicts in, dicts out. `StateGraph(schema)` maps channel
  names to the built-in policies; `None` means a dynamic (permissive) schema.
- **Nodes and routers.** `Py<PyAny>` callables are wrapped in the same `NodeFn` / router
  closures the Rust API uses. `node_from_python` builds the state dict, acquires the GIL with
  `Python::attach`, calls the callable and converts the returned dict (plus reserved
  `__goto__` / `__usage__` keys) back into `NodeOutput`.
- **GIL handling.** `CompiledGraph` methods call `py.detach(...)` around the engine, so the GIL
  is released while nodes run and re-acquired by each node's `Python::attach`. This avoids
  deadlocks between the calling thread and the scoped superstep threads.
- **Interrupts.** `langgraph_rs.interrupt(payload)` calls the Rust `context::interrupt`; a pause
  surfaces to Python as the `GraphInterrupt` exception carrying the payload, and `resume` feeds
  the answer back into the same re-executed node. `pyerr_to_error` maps the exception back to
  `Error::Interrupt`.
- **Errors and results.** Engine errors become `RuntimeError`; `run` returns
  `{"state": ..., "report": ...}`; `stream` returns chunk dicts; checkpoint queries return
  snapshot dicts.

## Retries, error routing and subgraphs

- **Retries.** `StateGraph::set_retry` / `add_node_with_retry` attach a `RetryPolicy`
  (`max_attempts`, `initial_backoff`, `multiplier`, `max_backoff`). `superstep::run_task`
  loops over attempts, sleeps the backoff between them, sums the usage of all attempts and
  records the attempt count on `NodeExecution`. `Error::Interrupt` short-circuits the retry
  loop.
- **Error routing.** `add_error_edge(from, handler)` registers a fallback node. When a node
  fails permanently, the executor records the failure (trace sink + `NodeExecution.error`),
  queues `Task { node: handler, error: Some(failure) }` for the next superstep and skips the
  failed node's outgoing edges. The handler sees the failure through the thread-local
  `last_error()`. Handler tasks are de-duplicated per superstep and take precedence over a
  normal edge to the same node; the failure travels through checkpoints, so resuming a run
  paused inside a handler keeps the error context.
- **Subgraphs.** `add_subgraph(name, Arc<CompiledGraph<S>>)` wraps the compiled graph in a
  normal node: it invokes the subgraph with the parent state, compares the serialized
  before/after states and emits `NodeOutput::replace` writes for every changed channel.
  `replace` bypasses reducers, so parent reducer channels are not appended twice; the
  executor applies replacements after the regular channel merge (and still validates that
  strict schemas declare them). Subgraphs share the state type and have no own checkpointer,
  state mapping or nested interrupts — an interrupt inside a subgraph surfaces as a node
  failure.

## Async runtime adapter (Tokio)

`src/adapters/tokio_runtime/` is the API surface for the `async` feature over the same kernel loop:

- **Builder.** `AsyncStateGraph` mirrors the sync builder for async node closures
  `Fn(S, AsyncContext) -> impl Future<Output = Result<NodeOutput>>`; it validates the same
  structural rules (entry point, targets, reserved names, conditional path maps).
- **Supersteps.** `AsyncBackend` awaits all tasks of a superstep with
  `futures::future::join_all`; the shared `pregel::run_loop` then processes outcomes,
  schedules, checkpoints and handles interrupts exactly like the sync `SyncBackend`. Pending
  I/O overlaps, but edge evaluation, de-duplication and the checkpoint lifecycle have one
  implementation.
- **Context.** Futures interleave, so the sync thread-local context cannot be used.
  `AsyncContext` is an `Arc<Mutex<..>>` handle that nodes use to report usage
  (`record_usage` / `record_tokens`), emit `custom` values, and read `last_error()`.
- **Checkpoints and HITL.** The shared loop owns the checkpoint lifecycle: initial
  thread-bound checkpoints, one after each superstep, and interrupted checkpoints
  (pre-superstep values + pending tasks) for node interrupts and `interrupt_before` /
  `interrupt_after`. `AsyncBackend` only persists the built checkpoint through the async
  saver, the sync saver, or the durability writer. Resume semantics (`paused_before` replay,
  multi-interrupt maps, resume history) live in the shared loop.
- **Retries.** `add_node_with_retry` / `set_retry` reuse the kernel `RetryPolicy`; the async
  runner sleeps with `tokio::time::sleep` between attempts and never retries interrupts.
  Duration, attempt counts and usage of all attempts land in the report and trace sinks.
- **Error routing.** `add_error_edge` queues the handler as a task with the `NodeFailure`, so
  `ctx.last_error()` works; handler tasks are de-duplicated per superstep and take precedence
  over a regular edge to the same node.
- **Scope.** Nodes, static/conditional edges, goto, `Send`, streaming, usage/trace,
  checkpointing, interrupts, retries, error routing, node caching, nested subgraphs and the
  Python async bindings are supported through the shared loop.

## Node-level caching

`kernel::cache` defines the `NodeCache` port (`get` / `put` / `clear`), the serializable
`CachedOutput` payload and `CachePolicy`. A policy is attached per node
(`StateGraph::set_cache`) together with a backend (`with_cache`, e.g. the `InMemoryCache`
adapter). `executor::superstep::run_task` computes the cache key from the node name and its
input channel values (or a custom key function), replays a hit as `NodeOutput::from_cached`
and records `NodeExecution.cached = true` with `attempts = 0`; on a miss it runs the node and
stores updates/replacements/goto/sends plus merged usage with the policy TTL. Errors are never
cached. The adapter currently keeps entries in memory (unbounded); the port is the extension
point for persistent caches.

## Visualisation

`kernel::graph::visualize::render_mermaid` takes a layout view (node names, edge tables,
entry, retries, error edges, interrupt hooks) so `CompiledGraph::to_mermaid` and the async
`AsyncCompiledGraph::to_mermaid` produce identical output. The renderer emits a
`graph TD` document: static edges as solid arrows, conditional edges through
`<node>_router_<n>{"router"}` diamonds with path-map labels (or an explanatory comment when
no path map exists), error edges labelled `on error`, and node labels annotated with
`retry xN` / `pause before` / `pause after`.

## Persistent checkpointers

The `Checkpointer` port stays small (`put` / `get` / `latest` / `history` / `threads`), so
adapters only translate a `Checkpoint` into their storage. The bundled adapters share one
strategy: encode the whole checkpoint as JSON, store it under `(thread_id, id)`, and keep a
per-thread index ordered by `step, created_at` for latest/history queries.

- `adapters::sqlite` (feature `sqlite`): one table with a `(thread_id, id)` primary key and
  an index for newest-first history. Needs a system SQLite library (`libsqlite3`).
- `adapters::redis` (feature `redis`): JSON strings under
  `langgraph_rs:checkpoint:{thread}:{id}`, a sorted-set index per thread and a set of thread
  ids; entries have no TTL unless the backend is configured for it.
- `adapters::postgres` (feature `postgres`): a table created on connect with the same
  ordering guarantees as SQLite.

Adapters are constructed before compiling (`SqliteSaver::open`, `RedisSaver::connect`,
`PostgresSaver::connect`) and passed to `CompileOptions::with_checkpointer`. They are
synchronous and hold a `Mutex` around their connection.

## Extension points

- **Custom checkpointer (adapter).** Implement `kernel::ports::Checkpointer` for `Send + Sync`
  storage: `put`, `get`, `latest`, `history`, optionally `threads`. The engine only appends and
  reads; `latest` must be the newest checkpoint and `history` newest-first. `resume_from` uses
  `get(thread, id)`, so retain old checkpoints.
- **Custom channel plugin (microkernel).** Implement `Plugin`, call
  `kernel.register_channel("my_spec", || Channel::reducer(...))`, then build a schema with
  `kernel.schema([(channel, "my_spec")])`. `BuiltinChannels` is the first plugin.
- **Custom trace adapter (port).** Implement `TraceSink` (or pass a closure) and attach it with
  `CompileOptions::new().with_kernel(Kernel::builder().with_trace_sink(sink).build())`; it
  receives every `NodeExecution` — feed logs, metrics, OTel or a database.
- **Custom reducers.** `Reducer::new(|current, incoming| ...)` or
  `StateSchema::reducer("total", |current, incoming| ...)`, attached with `.with_reducer`.
  Keep them pure; returning `Err` fails the run at merge time.
- **Typed state vs `JsonState`.** `State` gives compile-time field access and a strict schema
  that catches typo'd channels; `JsonState` gives runtime-shaped channels and needs
  `StateGraph::with_schema` to declare non-`LastValue` behaviour. Both must serialize to a
  JSON object.
- **Nodes.** Any `Fn(&S) -> Result<NodeOutput> + Send + Sync + 'static`; the builder stores it
  in an `Arc`, so graphs are cheap to clone. A node may call another compiled graph, an LLM,
  or bridge into a runtime it owns.
- **Sinks.** `stream_with` takes any `FnMut(StreamChunk)` — the natural seam for a frontend,
  progress bar or metrics collector.
- **Consumption.** `record_usage` / `record_tokens` / `NodeOutput::with_usage` feed any
  accounting system; use `RunReport::executions` for per-call granularity or `usage_by_node`
  for per-node totals.
- **Python.** Add methods to `PyStateGraph` / `PyCompiledGraph` in `src/adapters/python/graph.rs` (conversion helpers in `convert.rs`); the
  conversion helpers (`py_to_value`, `value_to_py`, `node_output_from_py`) keep the FFI layer
  thin.

## Known limitations and divergences

> Behavioural differences are tracked in [Compatibility](compatibility.md); the list there is
> grouped by language limits / extension-only API / data shapes / deliberate trade-offs and every
> entry was measured. The notes below are implementation-level additions.

- **Sync engine is thread-local.** The default engine runs sync nodes; parallel superstep
  workers inherit the run/step/collector context, but user code that spawns its own threads
  loses it. `interrupt()`, `custom()` and `current_node()` therefore only work on the
  executing thread. Async nodes use `AsyncContext` plus task-local run/step context.
- **Async adapter scope.** The async adapter shares the kernel Pregel loop and supports
  execution, streaming, checkpoints, HITL, retries, error routing, node caching, subgraphs
  and the Python bindings; its nodes receive the state by value (a clone per execution).
- **Persistent adapters.** SQLite/Redis/Postgres sync savers block while writing; native
  `AsyncPostgresSaver` / `AsyncRedisSaver` are available for async graphs, and Redis entries
  have no TTL by default.
- **Subgraphs.** `add_subgraph` embeds a same-type compiled graph as a node; mapped subgraphs
  (`add_subgraph_mapped`) support different state types, checkpoint namespaces and nested
  interrupts.
- **Interrupt checkpoint semantics.** A single interrupt keeps the pre-merge values, stores
  the successful siblings' writes as pending writes, and resumes only the interrupted tasks;
  multiple interrupts commit the successful siblings' values immediately. Interrupted nodes
  re-run from the top, so their side effects must be idempotent.
- **JSON state.** No non-serializable handles; integer/float fidelity is JSON's.
  `state_to_values` rejects non-object state with `Error::NonObjectState`.
- **`invoke_updates` starts from the patch only**, not from `S::default()`, so fields absent
  from the patch must be serde-defaultable.
- **Coarse hooks and node-only `Send`.** Only the first matching task is reported, with a `null`
  payload; routers are pure, and `Route` carries plain names, so fan-out with per-task state
  happens in the node via `NodeOutput::send`.
- **Checkpoint ids are UUID-shaped hex** (millis + sequence + step + hash), not the historical
  `thread-step-sequence` form; `InMemorySaver` keeps everything for the process lifetime with no
  pruning. Time travel is `resume_from(thread, id, value)`, which writes a `source="fork"`
  checkpoint unless a resume value is supplied.
- **Reducer errors are unwrapped**: they surface as `Error::Other` without the node name,
  unlike node errors, which are wrapped in `Error::Node`.
- **Retry/error timing.** Backoff sleeps happen on the task thread (a parallel superstep's
  other nodes have already joined before scheduling proceeds); only one failure per handler is
  routed per superstep, and handler failures are not retried by the handler's own policy.
- **Python specifics.** State is JSON (`JsonState`). Schema values may be built-in policy names
  (`last_value`, `append`, `add`, `messages`, ...) or Python callable reducers; `Send` and
  `Command` are exposed, as are `interrupt`, `RunControl`/`GraphDrained`, stores and savers.
  A node returns a dict of writes, a `Command`, `Send`-carrying routes, or `None`. Each Python node call re-acquires the GIL, so CPU-bound Python nodes do not
  benefit from superstep parallelism beyond what the GIL allows.
- **Usage is run-scoped, not checkpointed.** Resuming a thread starts a fresh report; usage
  reported before an interrupt is not replayed.

## Next steps

- [Overview](guides/graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](guides/graph-api/checklist.md) — The decisions a working graph needs, as a checklist
- [Define and update state](guides/graph-api/state.md) — Declare channels, reducers, messages and schema layers
