# Case studies

<p class="subtitle">Six runnable programs and the guide behind each.</p>

Each case below is a complete, runnable program in this repository, with the guide that explains the
mechanism it relies on. They are the shapes teams most often start from.

## Which case maps to which page

Each case links to a runnable example and the guide that explains the mechanism.

```mermaid
flowchart LR
    hub["a workflow to build"] --> approval["approval before<br/>a side effect"]
    hub --> retrieval["retrieval the<br/>model requests"]
    hub --> database["questions answered<br/>from a database"]
    hub --> pipeline["a long<br/>document pipeline"]
    hub --> revision["draft, critique,<br/>revise"]
    hub --> memory["conversations<br/>that remember"]
    approval --> e1["examples/interrupts"]
    retrieval --> e2["examples/agentic-rag"]
    database --> e3["examples/sql-agent"]
    pipeline --> e4["examples/parallelism-and-send"]
    revision --> e5["guides/workflows-and-agents"]
    memory --> e6["examples/memory-store"]
```

## 1. Approval before a side effect

A support agent drafts a reply, a human approves it, and only then does the graph execute the action.

- Graph: `interrupt()` inside the node that performs the side effect.
- Guide: [Interrupts](guides/interrupts.md), [Pause for human input](examples/interrupts.md).
- Why it fits: the pause is inside the node, so the action cannot run before the answer arrives.

## 2. Retrieval that the model requests

The model decides whether a question needs a search instead of searching on every turn.

- Graph: the agent loop with a retriever tool.
- Guide: [Build a retrieval agent](examples/agentic-rag.md), [Workflows and agents](guides/workflows-and-agents.md).
- Why it fits: a conditional edge after the model keeps the search optional.

## 3. Questions answered from a database

A question becomes a query, the tool runs it, and the model reports the rows.

- Graph: the agent loop with a query tool.
- Guide: [Build a query agent](examples/sql-agent.md).
- Why it fits: the tool owns the backend, so the graph does not change when the driver does.

## 4. A long document pipeline

A document is split, each chunk is summarised in parallel, and the summaries are merged.

- Graph: `Send` fan-out per chunk, with an `append` reducer merging the summaries.
- Guide: [Parallelism and Send](examples/parallelism-and-send.md), [Use Send and Command](guides/graph-api/send-command.md).
- Why it fits: the number of chunks is only known at runtime, which is what `Send` is for.

## 5. Draft, critique, revise

A draft is written, scored, and rewritten until the score passes a threshold.

- Graph: a loop with a quality gate and the recursion limit as the backstop.
- Guide: [Workflows and agents](guides/workflows-and-agents.md) (evaluator-optimiser).
- Why it fits: the exit condition lives in the router, so the loop always terminates.

## 6. Conversations that remember

A chat that carries context within a thread and facts across threads.

- Graph: `MessagesState` plus a checkpointer, with a store for cross-thread facts.
- Guide: [Memory](guides/memory.md), [Memory and stores](examples/memory-store.md).
- Why it fits: the checkpointer is per thread, the store is not, and the two compose at `compile()`.

## What each case has in common

- The graph is compiled once and invoked many times.
- State is a small set of channels; nothing is smuggled through globals.
- Every loop has an exit condition, and every pause is an `interrupt()`.
- The behaviour is covered by a snippet that CI executes.

## Next steps

- [LangGraph comparison](comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
- [Architecture](architecture.md) — Module map, the super-step algorithm and the checkpoint model
- [Run a local server](guides/local-server.md) — Exposing a compiled graph over HTTP without a built-in server
