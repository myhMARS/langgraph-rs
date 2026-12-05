# Case studies

<p class="subtitle">Six runnable programs and the guide behind each.</p>

The repository ships thirteen runnable programs under `examples/`, and each one isolates a single
mechanism: a state graph, a reducer, a router, an interrupt, a stream, a checkpoint, a fan-out, a tool,
an async chain, a store, a project layout, a usage report and a liveness check. This page maps every
program to the guide that explains it, then walks through the six shapes teams start from most often.
The programs are the shortest path from "the feature exists" to "the feature runs here", and the guides
are the shortest path from "it runs" to "it is the right design".

## The suite

Each feature directory holds three equivalent implementations of one program — a LangGraph reference, a
Python-binding version and a native Rust one — plus a comparison script that asserts they agree. That
structure is what makes the directory useful as documentation: the same graph appears twice in Python
and once in Rust, so a difference between the engines shows up as a failing comparison rather than as a
subtle behaviour change in production.

<figure class="dg">
--8<-- "snippets/diagrams/cases-example-map.svg"
<figcaption><strong>Figure 1.</strong> The example directories grouped by the guide that explains them: graph construction, persistence and pausing, observation and composition, then the deployment-shaped programs.</figcaption>
</figure>

Reading the picture left to right: each card on the left is an example directory, each card on the right
is the guide that explains the mechanism the directory demonstrates. The grouping is the reading order
for a new contributor — build a graph, then make it durable, then observe and compose it, then ship it.

## The programs

Every entry point below was executed against the working tree, and every target type-checks with
`cargo check --examples --features async`.

| Program | Entry point | What it teaches | Guide |
|---|---|---|---|
| `examples/quickstart/` | `cargo run --example quickstart_native` | A typed channel, a node, and a conditional loop that stops on a state value | [Minimal state graph](examples/minimal-state-graph.md) |
| `examples/state_reducers/` | `cargo run --example state_reducers_native` | Two nodes writing the same channels in one super-step, and what each reducer does with it | [Channels and reducers](examples/channels-and-reducers.md) |
| `examples/routing/` | `cargo run --example routing_native` | A conditional edge and a `Command` jump in one graph | [Conditional routing](examples/conditional-routing.md) |
| `examples/interrupt/` | `cargo run --example interrupt_native` | An `interrupt()` inside a node, the paused snapshot, and `resume` with an answer | [Pause for human input](examples/interrupts.md) |
| `examples/streaming/` | `cargo run --example streaming_native` | One run read through several stream modes | [Stream a run](examples/streaming.md) |
| `examples/checkpointing/` | `cargo run --example checkpointing_native` | A thread across runs, its history, and an `update_state` fork | [Checkpoints and time travel](examples/checkpoints-and-time-travel.md) |
| `examples/subgraph/` | `cargo run --example subgraph_native` | `Send` fan-out per item, a reducer join, and a compiled subgraph as a node | [Parallelism and Send](examples/parallelism-and-send.md) |
| `examples/tools/` | `cargo run --example tools_native` | A `ToolNode` with two tools, one of them reading injected state | [Build a retrieval agent](examples/agentic-rag.md) |
| `examples/async/` | `cargo run --example async_native --features async` | An async node chain and the per-node usage report | [Async nodes](examples/async-nodes.md) |
| `examples/store/` | `cargo run --example store_native` | A namespaced store, its search, and what outlives a thread | [Memory and stores](examples/memory-store.md) |
| `examples/app_structure/` | `cargo run --example docs_app_structure` | Where a graph, its schema and its runtime wiring live in a crate | [Application structure](guides/application-structure.md) |
| `examples/observability/` | `cargo run --example docs_observability` | The execution report a completed run returns | [Observability](guides/observability.md) |
| `examples/streaming-liveness/` | `python examples/streaming-liveness/compare.py --check` | That a live chunk arrives before the producing node finishes | [Event streaming](guides/event-streaming.md) |

Three of the directories are included verbatim by a guide, so they cannot drift: `quickstart/docs_snippet.rs`
by [Quickstart](getting-started/quickstart.md), `app_structure/docs_snippet.rs` by
[Application structure](guides/application-structure.md), and `observability/docs_snippet.rs` by
[Observability](guides/observability.md).

## How to run one

A native program needs nothing but the crate. The Python programs need the assembled package on
`PYTHONPATH`, and the LangGraph reference needs `langgraph` installed; the comparison script reports the
missing dependency instead of inventing a result.

```bash
cargo run --release --example routing_native
python python/build_package.py --release
python examples/routing/binding_demo.py
python examples/routing/compare.py --iterations 200
```

## Case 1: Approval before a side effect

A support agent drafts a reply, a human approves it, and only then does the graph perform the action.

- Graph: `interrupt()` inside the node that performs the side effect, with a checkpointer so the pause survives.
- Program: `examples/interrupt/`; the paused snapshot is read with `get_state`, and `resume` supplies the answer.
- Guide: [Interrupts](guides/interrupts.md), [Pause for human input](examples/interrupts.md).
- Why it fits: the pause sits inside the action's node, so the action cannot run before the answer arrives.

## Case 2: Retrieval that the model requests

The model decides whether a question needs a search instead of searching on every turn.

- Graph: the agent loop with a retriever as its only tool.
- Program: `examples/tools/` shows the same `ToolNode` wiring, with an injected-state tool beside a plain one.
- Guide: [Build a retrieval agent](examples/agentic-rag.md), [Workflows and agents](guides/workflows-and-agents.md).
- Why it fits: a conditional edge after the model keeps the search optional, and the loop ends when the model answers.

## Case 3: Questions answered from a database

A question becomes a query, the tool runs it, and the model reports the rows.

- Graph: the agent loop with a query tool.
- Program: `examples/tools/` keeps the tool boundary that this case depends on: the tool owns the backend.
- Guide: [Build a query agent](examples/sql-agent.md).
- Why it fits: the driver lives behind the tool, so the graph does not change when the database does.

## Case 4: A long document pipeline

A document is split, each chunk is summarised in parallel, and the summaries are merged.

- Graph: `Send` fan-out per chunk with an `append` reducer joining the summaries.
- Program: `examples/subgraph/` fans out per item with `Send`, joins through a reducer, then runs a compiled subgraph.
- Guide: [Parallelism and Send](examples/parallelism-and-send.md), [Use Send and Command](guides/graph-api/send-command.md).
- Why it fits: the number of chunks is only known at run time, which is the case `Send` exists for.

## Case 5: Draft, critique, revise

A draft is written, scored, and rewritten until the score passes a threshold.

- Graph: a loop with a quality gate, and the recursion limit as a backstop rather than the exit.
- Program: the evaluator-optimiser in [Workflows and agents](guides/workflows-and-agents.md).
- Guide: [Workflows and agents](guides/workflows-and-agents.md), [Fault tolerance](guides/fault-tolerance.md).
- Why it fits: the exit condition lives in the router and is computed from the state, so the loop terminates by design.

## Case 6: Conversations that remember

A chat that carries context within a thread and facts across threads.

- Graph: `MessagesState` plus a checkpointer for the thread, and a store for the facts.
- Program: `examples/store/` covers the store half; `examples/checkpointing/` covers the thread half.
- Guide: [Memory](guides/memory.md), [Memory and stores](examples/memory-store.md).
- Why it fits: the checkpointer is per thread and the store is not, and the two compose at `compile()`.

## What each case has in common

- The graph is compiled once and invoked many times.
- State is a small set of channels; nothing is smuggled through globals.
- Every loop has an exit condition reachable from the state, and every pause is an `interrupt()`.
- The behaviour is covered by a program that runs in this repository, so the guide cannot drift from the code.

## Common pitfalls

| Pitfall | Symptom | Fix |
|---|---|---|
| Copying a Python snippet without its imports | The program fails on `lg` or `add_messages` before the graph runs | Copy the whole block; every example page is self-contained |
| Running a demo without the assembled package | `ImportError` from the binding | Run `python python/build_package.py --release` and set `PYTHONPATH` |
| Expecting `compare.py` to pass without `langgraph` | The script reports the missing reference instead of comparing | Install the reference, or read the binding and native results |
| Choosing a case for its shape rather than its failure mode | The graph is right and the retry policy is missing | Read the fault-tolerance guide for the same case |
| Treating `examples/streaming-liveness/` as a benchmark | Timing assertions replace the ordering checks | Keep ordering assertions; wall-clock numbers belong in `benchmarks/` |

## Next steps

- [LangGraph comparison](comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
- [Compatibility](compatibility.md) — The migration path and the behavioural differences that remain
- [Performance report](performance-report.md) — Measurement method, optimisations and current results
