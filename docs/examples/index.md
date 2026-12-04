# Examples

<p class="subtitle">Twelve runnable examples covering the documented surface.</p>

Every example is a complete program: copy it into a file, run it, and the comment after each `print`
is the actual output. All of them were executed against a release build, and the same programs exist
against Python LangGraph in `docs/comparison/`.

<div class="grid cards" markdown>

-   __1. Minimal state graph__

    ---

    One node, one edge, one typed channel.

    [:octicons-arrow-right-24: Open](minimal-state-graph.md)

-   __2. Channels and reducers__

    ---

    `last_value`, custom reducers, and unwritten-channel defaults.

    [:octicons-arrow-right-24: Open](channels-and-reducers.md)

-   __3. Conditional routing__

    ---

    A router that loops until a condition holds.

    [:octicons-arrow-right-24: Open](conditional-routing.md)

-   __4. Pause for human input__

    ---

    Pause inside a node, inspect the state, resume with an answer.

    [:octicons-arrow-right-24: Open](interrupts.md)

-   __5. Stream a run__

    ---

    `values`, `updates` and `custom` chunks from one run.

    [:octicons-arrow-right-24: Open](streaming.md)

-   __6. Checkpoints and time travel__

    ---

    Replay a thread and fork it from an earlier step.

    [:octicons-arrow-right-24: Open](checkpoints-and-time-travel.md)

-   __7. Parallelism and `Send`__

    ---

    Two nodes in one super-step, then a per-item fan-out.

    [:octicons-arrow-right-24: Open](parallelism-and-send.md)

-   __8. Memory and stores__

    ---

    Cross-thread facts in a store.

    [:octicons-arrow-right-24: Open](memory-store.md)

-   __9. Async nodes__

    ---

    Awaiting nodes and running super-steps concurrently.

    [:octicons-arrow-right-24: Open](async-nodes.md)

-   __10. Stop a run early__

    ---

    Stop at a super-step boundary and keep what completed.

    [:octicons-arrow-right-24: Open](cooperative-stop.md)

-   __11. Build a retrieval agent__

    ---

    The agent loop where the model decides whether to search.

    [:octicons-arrow-right-24: Open](agentic-rag.md)

-   __12. Build a query agent__

    ---

    The same loop with a query tool instead of a retriever.

    [:octicons-arrow-right-24: Open](sql-agent.md)

</div>

## What each example exercises

The twelve examples cover distinct parts of the API, so they can be read in any order.

```mermaid
flowchart LR
    examples["the twelve examples"] --> basics["basics<br/>minimal graph, channels"]
    examples --> control["control flow<br/>routing, send, cooperative stop"]
    examples --> state["state and memory<br/>time travel, memory store"]
    examples --> async["concurrency<br/>async nodes, streaming"]
    examples --> agents["agents<br/>rag, query, interrupts"]
```

## The longer form

The repository's [`examples/`](https://github.com/myhMARS/langgraph-rs/tree/master/examples)
directory has three implementations per feature — the **LangGraph reference**, the **Python-binding**
version and the **native Rust** one — plus a comparison script that asserts all three agree.

## Next steps

- [Minimal state graph](minimal-state-graph.md) — The smallest complete graph: START, one node, END
- [Channels and reducers](channels-and-reducers.md) — How writes merge: last value, custom reducers, defaults
- [Conditional routing](conditional-routing.md) — A router that sends the run round a loop
