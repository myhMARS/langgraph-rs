# Architecture

<p class="subtitle">Module map, the super-step algorithm and the checkpoint model.</p>

`langgraph-rs` executes a graph with one loop: take the tasks scheduled for this iteration, run
their nodes, merge the writes, let the edges choose the next tasks, checkpoint, repeat. Everything
else in `src/` is either a declaration that feeds that loop or an adapter that observes it.

This page describes the implementation for contributors and for readers who need the exact
execution semantics: how the modules depend on each other, what happens inside one super-step, and
what a checkpoint records.

## The shape of the crate

The crate is a kernel surrounded by adapters, wired through port traits: the kernel holds the graph
model, the channel policies and the super-step loop, and never names a database, a runtime or a
language binding.

<figure class="dg">
--8<-- "snippets/diagrams/arch-module-map.svg"
<figcaption><strong>Figure 1.</strong> The public surface calls the kernel, the kernel defines the ports, and every adapter implements a port — so persistence, tracing and the Python bindings sit outside the engine.</figcaption>
</figure>

Read the three lanes as one dependency rule. The public surface (`graph/`, `pregel/`, `runtime/`)
calls into the kernel (`_internal/state.rs`, `ports.rs`, `plugin.rs`), and the adapters (`memory`,
the database savers, `tokio_runtime`, `python`) implement the traits the kernel declares. The
arrows therefore point inward, and the kernel has no downward arrow of its own: it never imports an
adapter, and `src/lib.rs` is only a facade that declares the modules and re-exports the flat
surface.

Three consequences follow:

- **Persistence is a trait, not a dependency.** `Checkpointer` in `ports.rs` is the whole contract
  the engine needs; `InMemorySaver`, `SqliteSaver`, `RedisSaver` and `PostgresSaver` are peers.
- **The same loop serves both APIs.** `pregel/run_loop.rs` is the only loop in the crate. The async
  adapter supplies a different backend for running a super-step, not a second implementation of
  scheduling or checkpointing.
- **Channel behaviour is resolved by name.** A schema stores channel *specs*; the `Kernel` turns a
  name into a `Channel`, which is how the Python bindings and the Rust API reach the same policies.

## Module map

| Path | Responsibility |
|---|---|
| `src/lib.rs` | facade: module declarations, the flat re-exports, `START` / `END` |
| `src/_internal/` | the kernel, which depends on no adapter |
| ├ `state.rs` | `State` / `JsonState`, `StateSchema`, `apply_updates` — the only place a write becomes a value |
| ├ `node.rs` | `NodeFn`, `NodeOutput`, `Route`, `PathMap`, `Send`, `Task` |
| ├ `command.rs` | `Command`: `resume`, `goto`, `update`, `send` |
| ├ `error.rs` | `Error`, `Interrupt`, `NodeFailure` |
| ├ `ports.rs` | `Checkpointer`, `AsyncCheckpointer`, `CheckpointSerializer`, `Store`, `TraceSink` |
| ├ `plugin.rs` | the microkernel: `Kernel`, `KernelBuilder`, `Plugin`, `ChannelFactory` |
| ├ `stream.rs` | `StreamChunk`, `StreamMode` |
| ├ `retry.rs`, `timeout.rs`, `cache.rs`, `usage.rs` | policies, cached outputs, consumption records |
| ├ `interop.rs` | LangGraph checkpoint conversion and the MessagePack codec |
| └ `lifecycle.rs` | lifecycle events |
| `src/channels.rs` | `Channel` policies and `reducers::{append, add, messages}` |
| `src/checkpoint.rs` | `Checkpoint`, `PendingWrite`, checkpoint-id generation |
| `src/graph/` | `StateGraph` builder, `CompiledGraph`, options, snapshots, threads, visualisation |
| `src/pregel/` | the loop and its parts: `run_loop`, `start`, `fresh`, `step`, `superstep`, `scheduling`, `checkpointing`, `pause`, `backend`, `pool` |
| `src/runtime/` | thread- and task-local run context: `interrupt`, `custom`, managed values, `RunControl` |
| `src/adapters/` | port implementations: `memory`, `sqlite`, `redis`, `postgres`, `tokio_runtime` (feature `async`), `python` (PyO3), `async_checkpointer` |
| `src/functional.rs`, `prebuilt.rs`, `managed.rs`, `store.rs`, `config.rs`, `types.rs` | functional API, `ToolNode` / `create_react_agent`, managed values, `BaseStore`, config helpers, a LangGraph-shaped re-export bundle |

`pregel` is declared `pub mod` in `lib.rs`, but every submodule inside it is `pub(crate)`, so the
module itself exports nothing: the engine is reached through `CompiledGraph`.

## Ports and the microkernel

A port is the narrow contract the kernel depends on; a plugin is a named factory the kernel
resolves at schema-construction time. The crate uses both, which keeps the engine free of
`if backend == …` branches.

- **Hexagonal core.** `kernel` is domain logic and `adapters` is infrastructure. `Checkpointer` and
  `TraceSink` are the seams; `InMemorySaver` and the PyO3 module implement or translate into them.
- **Microkernel composition.** `Kernel` holds named `ChannelFactory`s and `Arc<dyn TraceSink>`
  sinks. `Kernel::builtin()` installs `BuiltinChannels`, which registers `last_value`, `topic`,
  `topic_accumulate`, `topic_current`, `topic_no_accumulate`, `append`, `add`, `messages`,
  `any_value`, `ephemeral_value`, `untracked_value`, `delta` and `last_value_after_finish`.
  `Kernel::schema([(name, spec)])` turns those names into a `StateSchema`, so a graph definition
  refers to a capability by name instead of by constructor.
- **Compilation injects the kernel.** `CompileOptions::with_kernel(kernel)` copies the trace sinks
  into the compiled graph, and the executor calls each sink once per node execution.
- **Extension rules.** To add a channel policy, implement `Plugin` and register a factory; to add
  persistence or tracing, implement the port and attach the adapter through `CompileOptions` or
  `Kernel::builder()`. No kernel file changes either way.

## The super-step algorithm

A super-step is one iteration of `pregel::run_loop`: the unit that runs a set of nodes, merges their
writes, and decides what runs next. The recursion limit counts super-steps, and each iteration
writes one checkpoint.

<figure class="dg">
--8<-- "snippets/diagrams/arch-super-step-loop.svg"
<figcaption><strong>Figure 2.</strong> One iteration: check the budget, apply the pause gate, run the scheduled tasks, merge, schedule, checkpoint, and either loop or return the final state.</figcaption>
</figure>

The stages in order, as implemented:

1. **Seed the run.** `Values` serializes the typed input into channel values and builds the entry
   tasks, filtering `END`. `Updates` starts from an empty channel map, applies the patch through
   `apply_updates` and deserializes the result. `Resume` loads the requested or latest checkpoint,
   keeps its id as parent, applies an optional patch, and stamps a resume value onto every pending
   task.
2. **Short circuit.** No scheduled task returns the state immediately, which is why
   `continue_thread` on a finished thread is a no-op that returns the final state.
3. **Root checkpoints.** A fresh thread-bound run writes a step-0 `source="input"` checkpoint whose
   `next` is the pseudo task `[START]` and whose `parent_id` is the thread's previous latest
   checkpoint, then the checkpoint that carries the entry tasks. History therefore starts before
   the first node runs.
4. **Resolve the budget.** `RunConfig::recursion_limit` wins over the compiled limit, which is
   `DEFAULT_RECURSION_LIMIT` (10007) unless `LANGGRAPH_DEFAULT_RECURSION_LIMIT` overrides it.
   `iteration >= budget` fails with `Error::RecursionLimit`.
5. **Apply `interrupt_before`.** The first hooked task pauses the run: the checkpoint records
   `interrupted = true` and `paused_before = true`, an `Interrupt` chunk goes out with a `null`
   payload, and the call returns `Error::Interrupt`.
6. **Run the super-step.** One task runs inline. Two or more run on the process-wide pool, sized
   from the available parallelism and clamped to `2..=16`, with scoped threads as the fallback
   when a nested run cannot use the pool; results are collected in task order, which keeps the
   later merge deterministic. Each task picks its node, chooses `task.input` for a `Send` task or a
   clone of the state otherwise, installs the run context, and calls the node.
7. **Handle failures.** A node error is retried according to the node's `RetryPolicy`, and
   interrupts are never retried. A permanent failure becomes `NodeFailure { node, message,
   attempts }`; with an `add_error_edge` handler it is queued as a handler task, otherwise the run
   aborts with `Error::Node`.
8. **Record usage.** `record_usage` / `record_tokens` calls and any `NodeOutput::with_usage` value
   merge into one `Usage`. A `NodeExecution` (node, step, duration, attempts, usage) is appended to
   the run report and emitted as `StreamChunk::Usage`.
9. **Merge.** Results are folded in task order, `apply_updates` groups the writes per channel and
   applies each policy, and a merge error aborts before anything is committed. The values are
   deserialized back into `S` and emitted as `StreamChunk::Values`.
10. **Schedule.** For every executed node that did not call `goto`, static edges are added, then
    conditional edges evaluated against the merged state, then the `goto` targets. `END` and
    `START` drop out, names are de-duplicated in first-seen order, and `Send` tasks bypass the
    de-duplication because each carries its own input.
11. **Apply `interrupt_after`.** The step counter increments, the checkpoint is written with
    `next = next_tasks` and `interrupted = true`, and the `Interrupt` chunk and error follow, so
    `continue_thread` resumes with the work after the paused node.
12. **Loop or finish.** Empty `next_tasks` returns the final typed state; anything else becomes the
    next iteration's task list.

A node that raises an interrupt needs one extra rule, covered in
[Interrupt and resume](#interrupt-and-resume): the checkpoint holds the values from *before* the
step's merge and only the interrupted tasks, so successful siblings never run twice.

## Channel merging

`apply_updates` in `src/_internal/state.rs` is the only place a write becomes a value. Every merge
in the engine — node output, input patch, resume patch, subgraph publication — goes through it.

The state type it operates on must be `Clone + Default + Serialize + DeserializeOwned`. `Default`
fills channels a checkpoint does not carry, and the serde bounds are what make a merge a JSON-level
operation: the state is converted to and from `Map<String, Value>` at every boundary, which is also
why it has to serialize to an object rather than to a list or a scalar.

1. Writes are grouped into an `IndexMap<channel, (values, nodes)>` in result order. Because the
   superstep joins results in task order, the grouping and the error messages are deterministic
   even when the nodes ran in parallel.
2. Each channel resolves through the schema. A strict schema rejects an undeclared channel with
   `Error::UnknownChannel`; `StateSchema::dynamic` treats undeclared names as last-value channels;
   `StateSchema::declared_channels` drops the write silently.
3. `LastValue` fails with `Error::ConcurrentUpdate { channel, nodes, kind }` when the super-step
   wrote it more than once; otherwise the single write is kept.
4. `Topic` requires the current value to be absent, `null` or an array, and extends it with every
   write. An update that flattens to nothing drops the channel instead of materialising `[]`.
5. `Reducer` and `Delta` call the reducer once per super-step with the batch of writes as the
   second argument; with no stored value the fold starts from the first write. That batching is why
   `reducers::append_batch` exists next to `reducers::append`.
6. A named barrier keeps the writer names it has seen and opens when every expected name arrived.
   `NamedBarrierValueAfterFinish` adds a separate `finished` flag, so the channel only becomes
   available once the terminal super-step runs its finish pass. Static multi-source edges install
   such a barrier under the trigger name `join:<sources>:<target>`.

**Why `LastValue` rejects concurrent writes.** Last-write-wins is order-dependent, and in a
parallel super-step the "last" write is decided by thread scheduling: a silent winner would make
results irreproducible while looking correct. Rejecting the write turns that ambiguity into a
deterministic error that names the offending nodes and the fix — declare a reducer. It also
protects the checkpoint contract: a checkpoint has to represent one unambiguous state, because
resume replays it. Reducers must be pure and order-insensitive for the same reason; one that
depends on arrival order inherits task order and stays stable only as long as the graph does.

## Scheduling and de-duplication

- Work is collected per *executed node name*, not per task. Three `Send` workers that all have an
  edge to `finish` collect it three times and a `HashSet` cursor collapses them, so it runs once in
  the next super-step.
- De-duplication is by node name only: distinct edges collapse into one task, but two `Send` tasks
  to the same node do not, because each carries its own `arg`.
- A node reached by both a static edge and a `Send` runs twice in the same super-step, once with the
  state and once with the override. If both write a `LastValue` channel, that is a
  `ConcurrentUpdate`.
- `NodeOutput::goto` is an override, not an addition: a node that returned a target has its static
  *and* conditional edges skipped for that step.
- Routers run after the merge, once per executed source node, so they read post-superstep state.
- Deferred nodes (`add_node_deferred`, `set_deferred`) run only after the regular work of a step is
  exhausted.

## `Send` fan-out

`Send { node, arg }` is produced inside a node through `NodeOutput::send`, or by a router through
`Route::sends`. The executor validates the target node and the payload, then queues a
`Task { node, input }` for the next super-step. An object `arg` becomes the task's state override; a
non-object `arg` is kept as raw input and read as a scalar; `arg: None` runs the node with the
current state.

Fan-out tasks run concurrently and merge through normal channels, so the reduce channel needs a
reducer. Each task is persisted in the checkpoint's `next` list, which is what makes an interrupt in
the middle of a map/reduce step resumable.

## The checkpoint model

A checkpoint is the durable record of one thread at one instant: the channel values, the tasks that
are still scheduled, and the links that turn a series of checkpoints into a history.

<figure class="dg">
--8<-- "snippets/diagrams/arch-checkpoint-sequence.svg"
<figcaption><strong>Figure 3.</strong> One thread is one parent-linked history: the seeded input, one checkpoint per super-step, a paused checkpoint that keeps its pending tasks, and the resume that continues from it.</figcaption>
</figure>

A checkpoint is written only when both a checkpointer and a thread are present. The five moments
that produce one differ in four fields:

| Moment | `step` | `interrupted` | `paused_before` | `next` |
|---|---|---|---|---|
| fresh run start, before any node | 0 | false | false | `[START]`, then the entry tasks |
| `interrupt_before` pause | current | true | true | the task list including the paused node |
| a node called `interrupt()` (single) | current, pre-merge values | true | false | the interrupted tasks only |
| after a completed super-step | current + 1 | false | false | the next scheduled tasks |
| `interrupt_after` pause | current + 1 | true | false | the tasks following the paused node |

A thread written by the [quickstart](getting-started/quickstart.md) graph shows that shape directly.
Five checkpoints exist for a three-pass run: the seeded input, the checkpoint that holds the entry
tasks, and one after each super-step.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("increment", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_conditional_edges(
    "increment", lambda state: "increment" if state["value"] < 3 else lg.END
)

config = {"configurable": {"thread_id": "arch"}}
app = graph.compile(checkpointer=lg.InMemorySaver())
app.invoke({"value": 0}, config)

for snapshot in app.get_state_history(config):
    print(snapshot.metadata["source"], snapshot.next)
# loop ()
# loop ('increment',)
# loop ('increment',)
# loop ('increment',)
# input ('__start__',)
```

The newest row is first. The `input` row carries the pseudo task `START`, so the history starts
before the first node runs. The four `loop` rows come from the entry checkpoint and from the three
super-steps: `next` names `increment` while the router keeps looping, and is empty on the newest
row, after the router returned `END`.

```rust
// examples/checkpointing/native_demo.rs — the same history through the native API.
for snapshot in app.get_state_history("arch").unwrap() {
    println!("{:?}", snapshot.next);
}
```

The fields that matter: `id` is UUID-shaped hex built from millis, a sequence number, the step and
a hash, so LangGraph can read it as `bytes.fromhex(id.replace("-", ""))`; `thread_id`, `step`,
`values` (all channels as one JSON object), `next` (`Vec<Task>` with `node`, optional `input` and
optional `resume`), `parent_id`, `created_at_millis`, and the pause-only extras `deferred_routes`,
`resume_tasks`, `completed_tasks` and `goto_sources`.

`DeltaChannel` values are the exception to `values` being a complete map. A checkpoint that is not
due for a snapshot omits the channel and records the step's batch in `delta_writes`; a snapshot
checkpoint stores the value under an internal marker and serializes it as LangGraph's
`_DeltaSnapshot` MessagePack ext type 7. Readers rebuild the channel from the newest snapshot plus
the `delta_writes` of every later checkpoint, so `get_state`, `get_state_history`, resume and the
streamed `values` chunk all see the materialized value.

`InMemorySaver` keeps `Mutex<HashMap<thread_id, Vec<Checkpoint>>>` in insertion order: `latest`
returns the last element, `history` returns the reversed list, and a poisoned lock is recovered
through `into_inner`. `InMemorySaver::new()` keeps structured checkpoints and skips serialization;
`with_serializer(Arc<dyn CheckpointSerializer>)` stores `(type, bytes)` instead and decodes on every
read. The native `SqliteSaver` takes the same port (`open_with_serializer`), writes the type tag and
hex-encoded payload into `encoding` / `payload`, and falls back to a JSON payload when no serializer
is configured.

A graph compiled with a checkpointer requires a thread at run time. Without `thread_id`,
`checkpoint_ns` or `checkpoint_id` the run fails with `Checkpointer requires one or more of the
following 'configurable' keys: thread_id, checkpoint_ns, checkpoint_id` — before any node runs.

How the write happens is governed by `Durability`, which defaults to `Async`. With `Async` the engine
spawns a background writer for a saver that is not in memory and queues each checkpoint to it, so a
slow database does not stall the loop; `Sync` writes inline, and `Exit` persists only the initial,
interrupt and final checkpoints. An in-memory saver never gets a writer, because it cannot block.

## Interrupt and resume

An interrupt parks a run at a node boundary: the checkpoint records the pause, and a later resume
re-enters the loop at that checkpoint. A node raises one by calling `interrupt(payload)`.

1. The first execution takes no resume value and returns `Err(Error::Interrupt(Interrupt { node,
   value: payload }))`. Calling `interrupt()` outside a running node is an error
   (`interrupt() can only be called from inside a running graph node`).
2. The executor keeps the interrupt variant re-tagged with the executing node, writes a checkpoint
   from the values *before* this super-step's merge with `interrupted = true`, emits a
   `StreamChunk::Interrupt`, and returns the error.
3. A caller either inspects `error.interrupt()` / `Error::is_interrupt()`, or reads the state and
   sees `interrupted == true` with `next == [interrupted node]`.
4. A resume loads the checkpoint, applies any patch through the channels, stamps `resume` onto every
   pending task and re-enters the loop at the checkpoint's step.
5. **The interrupted node runs again from the top.** At the same `interrupt()` call the installed
   context now returns the resume value instead of pausing, so everything the node did before that
   call happens twice. Execution then continues normally from the node's writes.

| Resume call | Use |
|---|---|
| `resume(thread, value)` | hand a value to the pending `interrupt()` |
| `resume_with_updates(thread, value, updates)` | edit channels before continuing |
| `resume_from(thread, checkpoint_id, value)` | continue from an older checkpoint |
| `replay_from(thread, checkpoint_id)` | re-run from a checkpoint with no resume value |
| `continue_thread(thread)` | continue a thread paused by a static hook |
| `resume_command(thread, Command::resume(value))` | resume through the `Command` object |

**Sibling writes and routes.** A single-interrupt checkpoint keeps the interrupted tasks plus the
static and conditional routing seeds of the siblings that completed, and stores their writes as
pending writes. On resume the interrupted nodes re-run, the pending writes are replayed, and the
sibling routes become the next tasks; the siblings themselves are not executed again. With several
pending interrupts, the successful siblings' values are merged immediately and only the interrupted
tasks are kept.

**`paused_before`.** An `interrupt_before` pause checkpoints the pending tasks with
`paused_before = true`. On resume the flag becomes `skip_interrupt_before`, suppresses the hook for
exactly one iteration and is cleared, so the node finally runs instead of pausing forever. An
`interrupt_after` pause needs no flag: its checkpoint already holds the post-superstep values and
the following tasks. Hook payloads are `Value::Null`; only `interrupt()` carries a question, which
is why `continue_thread` on a thread paused by `interrupt()` re-raises the interrupt.

## Streaming

A stream chunk is a typed record of something the engine did; the executor produces it
synchronously into a `FnMut(StreamChunk)` sink on the calling thread.

| Variant | When | Payload |
|---|---|---|
| `Usage { execution }` | per node, before its writes merge | `NodeExecution` (node, step, duration, usage) |
| `Updates { step, node, update }` | per node that wrote channels, in task order | `{channel: write}` |
| `Custom { node, value }` | per `custom()` / `push_custom()` | arbitrary JSON |
| `Values { step, values }` | once per super-step, after the merge | the full state object |
| `Checkpoint { checkpoint_id }` | every persisted checkpoint | the id |
| `Interrupt { node, value }` | before returning `Error::Interrupt` | the payload, `null` for hooks |

Ordering inside one super-step is: per-node `Usage` / `Custom` / `Updates` in task order, then
`Values`, then `Checkpoint`, then an optional `Interrupt`. An `interrupt_before` pause yields a
`Checkpoint` and an `Interrupt` with no updates at all.

The enum carries eleven variants; `Message`, `Tool`, `Task`, `Debug` and `Subgraph` cover the
transformer, tool-event, task-lifecycle, debug and nested-graph cases. `Usage` and `Interrupt` have
no `StreamMode`, so mode filtering always forwards them. `stream` collects the chunks, and
`stream_with` delivers them to a callback and returns the final state — or returns `Err` on an
interrupt *after* the chunks were delivered.

## Consumption tracking

Every node execution produces a `NodeExecution { node, step, duration_millis, attempts, cached,
error, usage }`, whether or not the node reports anything.

- **Automatic duration.** `superstep::run_task` measures the wall-clock time around the node call.
- **Reported usage.** `record_usage(usage)` and `record_tokens(input, output)` push records into the
  thread-local context; `NodeOutput::with_usage` attaches one to the return value. All records of
  one execution are summed by `Usage::merge`: tokens and cost add, the model is the first non-empty
  value, metadata keys merge.
- **Aggregation.** `RunReport` keeps executions in run order and offers `usage_by_node()`,
  `total_usage()`, `total_tokens()` and `total_cost_usd()`. `CompiledGraph::run` returns a
  `RunOutcome` (state plus report); `invoke` discards the report to keep its state-only signature.
- **Live streaming.** `StreamChunk::Usage` is emitted per node before its writes merge. The report
  is not persisted in checkpoints, so a resumed run reports only the nodes it executed.

## Retries, error routing and subgraphs

- **Retries.** `set_retry` and `add_node_with_retry` attach a `RetryPolicy` (attempts, initial
  backoff, multiplier, maximum backoff, jitter, optional message predicates). `run_task` loops over
  attempts, sleeps the backoff between them, sums the usage of all attempts, and records the attempt
  count. `Error::Interrupt` short-circuits the loop.
- **Error routing.** `add_error_edge(from, handler)` registers a fallback node. When a node fails
  permanently, the executor records the failure, queues `Task { node: handler, error: Some(failure)
  }` for the next super-step and skips the failed node's outgoing edges. The handler reads
  `last_error()`; handler tasks are de-duplicated per super-step and take precedence over a regular
  edge to the same node.
- **Subgraphs.** `add_subgraph(name, Arc<CompiledGraph<S>>)` wraps a compiled graph in a normal
  node: it invokes the child with the parent state, compares the serialized before and after, and
  emits `NodeOutput::replace` writes for the channels that changed. `replace` bypasses reducers, so
  a parent reducer channel is not appended twice. The child inherits the parent's saver at compile
  time, and its checkpoint namespace is `<parent_ns>|<name>:<task_id>`.

## The async adapter

`src/adapters/tokio_runtime/` is the API surface for the `async` feature and reuses the same kernel
loop.

- **Builder.** `AsyncStateGraph` mirrors the sync builder for async node closures
  `Fn(S, AsyncContext) -> impl Future<Output = Result<NodeOutput>>`. Note the signature: state by
  value plus a context, where the sync graph takes `&S`.
- **Super-steps.** `AsyncBackend` overlaps the tasks of one super-step under a bounded window,
  while `pregel::run_loop` keeps scheduling, merging, checkpointing and interrupt handling in one
  implementation for both backends.
- **Context.** Futures interleave, so the sync thread-local context cannot be used. `AsyncContext`
  is an `Arc<Mutex<..>>` handle for usage, custom values and `last_error()`; the free functions in
  `runtime` also work inside async nodes because they check the task-local context first.
- **Persistence and HITL.** The shared loop owns the checkpoint lifecycle — the root checkpoints,
  one per super-step, and the interrupted checkpoints. `AsyncBackend` only persists the built
  checkpoint through an async saver, a sync saver, or the durability writer. `BlockingSaver` offloads
  a synchronous saver to a small blocking runtime so a Tokio worker never blocks.
- **Retries and errors.** `RetryPolicy` is the kernel type; the async runner sleeps with
  `tokio::time::sleep` between attempts and never retries interrupts. `add_error_edge` queues the
  handler task with the `NodeFailure`, and `ctx.last_error()` reads it.

## The Python bindings

The bindings, behind the `python` feature, are a thin translation layer over the engine.

- **State.** Python uses `JsonState`: dicts in, dicts out. `StateGraph(schema)` maps channel names to
  the built-in kernel policies, and `None` means a dynamic schema.
- **Nodes and routers.** `Py<PyAny>` callables are wrapped in the same `NodeFn` and router closures
  the Rust API uses; the returned dict, including the reserved `__goto__` and `__usage__` keys, is
  converted into `NodeOutput`.
- **GIL handling.** Compiled-graph methods call `py.detach(...)` around the engine, so the GIL is
  released while nodes run and re-acquired by each node's attach. This avoids a deadlock between the
  calling thread and the scoped superstep threads.
- **Interrupts.** `langgraph_rs.interrupt(payload)` calls the Rust `interrupt`; a pause surfaces to
  Python as `GraphInterrupt` carrying the payload, and `resume` feeds the answer back into the
  re-executed node.
- **Errors and results.** Engine errors become `RuntimeError` subclasses; `run` returns state plus
  report, `stream` returns chunk dicts, and checkpoint queries return snapshot dicts.

## Node-level caching

`_internal/cache.rs` defines the `NodeCache` port (`get` / `put` / `clear`), the serializable
`CachedOutput` payload and `CachePolicy`. A policy is attached per node (`set_cache`) together with a
backend (`with_cache`). On a hit, `run_task` replays `CachedOutput` and records
`NodeExecution.cached = true` with `attempts = 0`; on a miss it runs the node and stores updates,
replacements, `goto`, `Send`s and merged usage under the policy TTL. Errors and interrupts are never
cached. Backends: `InMemoryCache`, `SqliteCache`, `RedisCache`, `PostgresCache`.

## Visualisation

`CompiledGraph::to_mermaid` and `AsyncCompiledGraph::to_mermaid` share one renderer, which takes a
layout view (node names, edge tables, entry, retries, error edges, interrupt hooks) and emits a
`graph TD` document: static edges as solid arrows, conditional edges through
`<node>_router_<n>{"router"}` diamonds labelled from the path map, error edges as dashed
`on error` arrows, and node labels annotated with `retry xN`, `pause before` or `pause after`.

`to_dot()` produces the Graphviz counterpart; `draw_png()` shells out to `dot` and fails when
Graphviz is absent. `to_ascii()` and `graph_spec()` cover terminal output and machine-readable
inspection.

## Persistent checkpointers

The `Checkpointer` port stays small — `put`, `get`, `latest`, `history`, `threads`, plus the
optional administration calls — so each adapter only translates a `Checkpoint` into its storage.
The bundled adapters share one strategy: encode the whole checkpoint as JSON, store it under
`(thread_id, id)`, and keep a per-thread index ordered by `step` and `created_at` for
latest/history queries.

| Backend | Storage | Notes |
|---|---|---|
| `sqlite` | one table, `(thread_id, id)` primary key, index for newest-first history | needs a system SQLite unless `sqlite-bundled` is used |
| `redis` | JSON under `langgraph_rs:checkpoint:{thread}:{id}`, a sorted-set index per thread and a set of thread ids | entries have no TTL unless the backend is configured for it |
| `postgres` | a table created on connect | the same ordering guarantees as SQLite |

Adapters are constructed before compiling (`SqliteSaver::open`, `RedisSaver::connect`,
`PostgresSaver::connect`) and passed through `CompileOptions::with_checkpointer`. The synchronous
adapters hold a `Mutex` around their connection and block while writing; `AsyncPostgresSaver` and
`AsyncRedisSaver` are the native async counterparts.

## Extension points

- **Custom checkpointer.** Implement `Checkpointer` for `Send + Sync` storage; `latest` must return
  the newest checkpoint, `history` newest-first, and old checkpoints have to be retained because
  `resume_from` reads them by id.
- **Custom channel plugin.** Implement `Plugin`, call `kernel.register_channel(name, factory)`, then
  build a schema with `kernel.schema([(channel, name)])`.
- **Custom trace adapter.** Implement `TraceSink` (or pass a closure) and attach it through
  `CompileOptions::with_kernel(Kernel::builder()…build())`; it receives every `NodeExecution`.
- **Custom reducers.** `Reducer::new(|current, incoming| …)` or `StateSchema::reducer(name, …)`.
  Keep them pure; returning `Err` fails the run at merge time.
- **Typed state or `JsonState`.** `State` gives compile-time field access and a strict schema that
  catches a misspelled channel; `JsonState` gives runtime-shaped channels and needs
  `StateGraph::with_schema` to declare anything other than last-value. Both must serialize to a JSON
  object.
- **Nodes.** Any `Fn(&S) -> Result<NodeOutput> + Send + Sync + 'static`. The builder stores it in an
  `Arc`, so graphs clone cheaply, and a node may call another compiled graph.
- **Sinks and consumption.** `stream_with` takes any `FnMut(StreamChunk)`, and `record_usage` /
  `record_tokens` / `NodeOutput::with_usage` feed any accounting system.

## Common pitfalls

| Symptom | Cause | Fix |
|---|---|---|
| `Checkpointer requires one or more of the following 'configurable' keys` | the graph was compiled with a saver and run without a thread | pass `RunConfig::with_thread` in Rust, or `{"configurable": {"thread_id": …}}` in Python |
| `Error::ConcurrentUpdate` | two nodes wrote one `LastValue` channel in the same super-step | declare a reducer for that channel |
| `Error::UnknownChannel` | a write named a channel the strict schema does not declare | declare the channel, or use `StateSchema::dynamic` |
| `Error::NonObjectState` | the state type serializes to a list or a scalar, for example a newtype or an enum | use a struct with named fields |
| A node's pre-interrupt side effects happen twice | the paused node re-runs from the top on resume | make the node idempotent, or move the side effect after `interrupt()` |
| `stream_with` returns an error after the chunks arrived | the graph interrupted during the run | treat the chunks as delivered and inspect the interrupt payload |
| A custom value emitted immediately before an interrupt is missing | the failed task's result is discarded | emit the value after the `interrupt()` call returns |

## Known limitations and divergences

> Behavioural differences are tracked in [Compatibility](compatibility.md), grouped by language
> limits, extension-only API, data shapes and deliberate trade-offs, and every entry there was
> measured. The notes below are implementation-level additions.

- **The sync engine is thread-local.** Parallel superstep workers inherit the run context, but user
  code that spawns its own threads loses it, so `interrupt()`, `custom()` and `current_node()` only
  work on the executing thread. Async nodes use `AsyncContext` plus the task-local context.
- **Async nodes take the state by value**, which is one clone per execution.
- **Sync persistent savers block** while writing. The native async savers exist for async graphs, and
  Redis entries have no TTL by default.
- **Subgraphs.** `add_subgraph` embeds a same-type compiled graph; `add_subgraph_mapped` supports a
  different state type, a checkpoint namespace and nested interrupts.
- **Interrupt checkpoint semantics.** A single interrupt keeps the pre-merge values and the
  siblings' writes as pending writes, and resumes only the interrupted tasks; several interrupts
  commit the siblings' values immediately.
- **JSON state.** No non-serializable handles, and integer/float fidelity is JSON's.
- **`invoke_updates` starts from the patch only**, not from `S::default()`, so fields absent from
  the patch must be serde-defaultable.
- **Coarse hooks and node-only `Send`.** Only the first matching task is reported, with a `null`
  payload, and `Route` carries plain names, so per-task state has to come from `NodeOutput::send`.
- **Checkpoint ids are UUID-shaped hex** (millis, sequence, step, hash), and `InMemorySaver` keeps
  every checkpoint for the process lifetime with no pruning.
- **Reducer errors are unwrapped**: they surface as `Error::Other` without the node name, unlike node
  errors, which are wrapped in `Error::Node`.
- **Retry and error timing.** Backoff sleeps happen on the task thread, one failure per handler is
  routed per super-step, and handler failures are not retried by the handler's own policy.
- **Python specifics.** State is JSON; schema values may be built-in policy names or Python callable
  reducers. Each Python node call re-acquires the GIL, so CPU-bound Python nodes do not benefit from
  superstep parallelism beyond what the GIL allows.
- **Usage is run-scoped, not checkpointed.** Resuming a thread starts a fresh report.

## Next steps

- [Overview](guides/graph-api/index.md) — Model a workflow as state, nodes and edges
- [Build checklist for the Graph API](guides/graph-api/checklist.md) — The decisions a working graph needs, as a checklist
- [Define and update state](guides/graph-api/state.md) — Declare channels, reducers, messages and schema layers
