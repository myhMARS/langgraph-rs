# Async nodes

<p class="subtitle">Awaiting nodes and concurrent super-steps.</p>

An async node is a coroutine instead of a plain function. The graph shape does not change — the same
channels, edges and merge rules apply — but the executor does: nodes of one super-step are awaited
concurrently, and `ainvoke` / `astream` return control to the event loop instead of occupying a
worker thread.

## The problem

Two independent lookups should run at the same time, and the calling program is already async. The
program below replaces a sync node with a coroutine, awaits the run, and collects the same update
chunks the sync path produces.

<figure class="dg">
--8<-- "snippets/diagrams/ex-async-superstep.svg"
<figcaption><strong>Figure 1.</strong> The Python binding reaches the Tokio runtime through one bridge per call; inside a super-step the async nodes are awaited concurrently, and the writes merge once.</figcaption>
</figure>

The bridge is the part that costs time, and its cost has a shape: one wake-up per call between asyncio
and Tokio, measured at roughly 0.165 ms warm in the performance report, plus the per-node work. The
Rust side pays neither, which is why the native numbers for this page are the widest gap in the
report.

## The program

```python
import asyncio
import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0)
    return {"value": state["value"] + 1}


graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)
app = graph.compile()


async def main():
    final = await app.ainvoke({"value": 0})
    chunks = [chunk async for chunk in app.astream({"value": 0}, stream_mode="updates")]
    return final, chunks


print(asyncio.run(main()))
```

```text
({'value': 1}, [{'slow': {'value': 1}}])
```

`add_node` accepts a coroutine function directly; it is awaited in place, so the node still returns a
mapping of writes. `ainvoke` is the async twin of `invoke` and returns the same merged state, and
`astream` is an async iterator whose chunks have exactly the shapes the sync `stream` produces.

## Two nodes in one super-step

Concurrency comes from the super-step, not from the node: one async node runs alone, two independent
ones are awaited together.

```python
import asyncio
import langgraph_rs as lg


async def fetch_a(state):
    await asyncio.sleep(0.01)
    return {"trace": ["a"]}


async def fetch_b(state):
    await asyncio.sleep(0.01)
    return {"trace": ["b"]}


graph = lg.StateGraph({"trace": "append"})
graph.add_node("fetch_a", fetch_a)
graph.add_node("fetch_b", fetch_b)
graph.add_edge(lg.START, "fetch_a")
graph.add_edge(lg.START, "fetch_b")
graph.add_edge("fetch_a", lg.END)
graph.add_edge("fetch_b", lg.END)

print(sorted(asyncio.run(graph.compile().ainvoke({"trace": []}))["trace"]))
```

```text
['a', 'b']
```

Both nodes are scheduled by their edges from `START`, so both are awaited in the first super-step.
Their writes merge afterwards through `append`, which is why the result is printed sorted: the
completion order of two concurrent tasks is not part of the contract.

## The AsyncStateGraph builder

`AsyncStateGraph` builds a graph whose compiled form is driven by the runtime rather than by the
calling thread. It takes the same declarations as `StateGraph`.

```python
import asyncio
import langgraph_rs as lg


async def slow(state):
    await asyncio.sleep(0)
    return {"value": state["value"] + 1}


async def main():
    graph = lg.AsyncStateGraph({"value": "last_value"})
    graph.add_node("slow", slow)
    graph.add_edge(lg.START, "slow")
    graph.add_edge("slow", lg.END)
    return await graph.compile().ainvoke({"value": 0})


print(asyncio.run(main()))
```

```text
{'value': 1}
```

The builder is specific to this package rather than to LangGraph, and its `astream` collects the chunks
of a run instead of yielding them per super-step. For incremental delivery, `StateGraph` with `async
def` nodes is the supported path — see [Compatibility](../compatibility.md).

## The same graph in Rust

The native async graph takes the state by value and a context argument, and returns a boxed future.

```rust
// examples/async/native_demo.rs — the async chain against the native API.
use langgraph_rs::tokio_runtime::{AsyncContext, AsyncStateGraph};
use langgraph_rs::{
    NodeOutput, RunConfig, State, StateSchema, Usage, record_tokens, record_usage, reducers,
};

AsyncStateGraph::<AgentState>::new()
    .add_node(
        "retrieve",
        |state: AgentState, _context: AsyncContext| async move {
            // Consumption is reported from inside the node, like a real retriever would.
            record_usage(
                Usage::new()
                    .with_model("text-embedding-3-small")
                    .with_input_tokens(64),
            )?;
            Ok(NodeOutput::new()
                .set("answer", format!("context for `{}`", state.question))
                .set("trace", json!(["retrieve"])))
        },
    )
    .add_node(
        "generate",
        |state: AgentState, _context: AsyncContext| async move {
            record_tokens(512, 96)?;
            Ok(NodeOutput::new()
                .set("answer", format!("answer based on: {}", state.answer))
                .set("trace", json!(["generate"])))
        },
    )
    .add_edge(langgraph_rs::START, "retrieve")
    .add_edge("retrieve", "generate")
    .set_finish_point("generate")
    .compile()
    .expect("graph compiles")
```

`invoke` on the async graph takes no `RunConfig` (`graph.invoke(&input).await`), while `run` takes one
and returns a `RunOutcome` with a usage report. The same file prints that report to stderr: total
tokens, total cost and total duration, then tokens per node.

## Why it works

1. `add_node` stores the coroutine function; when its task is scheduled, the executor awaits it and
   reads the returned mapping.
2. Every task of a super-step is awaited before the step merges, so two independent nodes overlap in
   time while neither can observe the other's writes.
3. The merged writes go through the same channels as a sync graph, so a reducer behaves identically.
4. `ainvoke` completes when no task is left, and returns the merged state; `astream` yields a chunk per
   node as each await finishes.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A blocking call in an async node | Every other task in the step waits for it | Use `await` on an async client, or move the work to a thread |
| Calling `app.ainvoke(...)` without awaiting | A coroutine object is returned and the run never happens | `await` it, or drive it with `asyncio.run` |
| Expecting concurrency from one async node | A single task has nothing to overlap with | Schedule at least two tasks in the step |
| Assuming `AsyncStateGraph.astream` is incremental | It collects the chunks of the run | Use `StateGraph` with async nodes |
| Reading the completion order of two tasks | It is not defined | Merge through a reducer and sort if order matters |

## Next steps

- [Stop a run early](cooperative-stop.md) — Stop at a super-step boundary and keep the completed work
- [Build a retrieval agent](agentic-rag.md) — The agent loop where the model decides whether to retrieve
- [Build a query agent](sql-agent.md) — The agent loop where the model writes a query instead of searching
