# Parallelism

<p class="subtitle">Supersteps, fan-out, joins and the ordering guarantees behind them.</p>

A Pregel superstep is the unit of concurrency. Every task that is ready at the start of the step runs
before the step ends; writes are merged once, in task order, and only then does routing choose the
next step. That single rule explains both the parallelism and the determinism of the engine.

## Nodes in one superstep

Two static edges out of `START` put both nodes in the first superstep:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"out": "append"})
graph.add_node("a", lambda state: {"out": ["a"]})
graph.add_node("b", lambda state: {"out": ["b"]})
graph.add_node("merge", lambda state: {"out": ["merge"]})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge(["a", "b"], "merge")
graph.add_edge("merge", lg.END)

print(graph.compile().invoke({"out": []}))   # {'out': ['a', 'b', 'merge']}
```

`add_edge(["a", "b"], "merge")` is not two independent edges. The builder creates a
`join:a+b:merge` barrier; each source writes its name, and `merge` is scheduled only once both names
are present. The target therefore runs once even when the sources finish in different supersteps.

## Writes merge after the step

Results are folded in task order before any routing happens. A channel decides what multiple writes
mean:

| Channel | Concurrent writes |
|---|---|
| `last_value` | rejected with `ConcurrentUpdate` unless both writes are identical |
| `any_value` | last write wins |
| `append` / reducer | folded left-to-right in task order |
| `topic` | all writes appended |

This is why fan-out normally writes through a reducer. Two nodes writing the same `last_value`
channel is an ambiguity, not a merge policy, and the engine reports it instead of silently choosing a
winner.

## Dynamic fan-out with `Send`

`Send` creates one task per item and bypasses node-name de-duplication, so the same node can run
several times in one superstep with different inputs:

```python
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("dispatch", lambda state: {})
graph.add_node("worker", lambda state: {"items": [state["i"]]})
graph.add_conditional_edges(
    "dispatch", lambda state: [lg.Send("worker", {"i": i}) for i in range(3)]
)
graph.add_edge(lg.START, "dispatch")

print(graph.compile().invoke({"items": []}))   # {'items': [0, 1, 2]}
```

Each worker receives the `Send` argument as its input state. Use a commutative reducer when the
order of worker completion should not matter.

## Seeing tasks and triggers

`stream_mode="tasks"` reports a start and a finish event for every task. The trigger names the
channel that scheduled it:

| Trigger | Meaning |
|---|---|
| `branch:to:<node>` | one static or conditional edge |
| `join:<sources>:<node>` | a multi-source join barrier opened |
| `__pregel_push` | a `Send` task |

Task start events are emitted as soon as a task begins; completion events arrive in task order at the
end of the superstep. With several workers, the start order can vary while the merged state stays
deterministic.

## Async graphs

`AsyncStateGraph` uses the same superstep semantics: ready nodes are awaited concurrently, then
their writes are merged once. A synchronous node blocks its worker thread, so use `async def` nodes
when the work is I/O-bound.

## Failure and cancellation

- A node exception is retried according to its `RetryPolicy`; permanent failure aborts the
  superstep before its writes commit.
- An `interrupt` pauses the graph with the interrupted tasks pending; successful siblings keep their
  writes and never run twice on resume.
- A cooperative stop waits for the current superstep boundary and keeps what was committed.

## Rules of thumb

- Fan out without a join when the branches are independent.
- Fan out with `add_edge([sources], target)` when the target needs every branch.
- Use `Send` when the number of branches is data-dependent.
- Merge with `append`, `add`, a custom reducer, or `topic` — not with `last_value`.
- Keep node functions pure; side effects in parallel nodes are ordered by completion, not by edge
  declaration.

## Related pages

- [Use Send and Command](graph-api/send-command.md) — `Send`, `Command` and routing.
- [Parallelism and Send example](../examples/parallelism-and-send.md) — the runnable version.
- [Subgraphs](subgraphs.md) — nested graphs and namespace isolation.
- [Streaming](streaming.md) — task, values and custom chunks.

## Next steps

- [State and memory](persistence/index.md) — Checkpoints for a thread, stores for data that outlives it
- [Checkpointers](persistence/checkpointers.md) — Save, inspect and resume a thread's state
- [Stores](persistence/stores.md) — Cross-thread key/value memory with namespaces and search