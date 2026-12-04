# Functional API

<p class="subtitle">Wrap ordinary functions with persistence, interrupts and streaming.</p>

The Functional API wraps ordinary functions with the runtime's features — persistence, interrupts,
streaming — without describing a graph. It fits logic that is already a function with `if` / `else`
and loops and only needs the durability machinery.

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task
from langgraph_rs.checkpoint.memory import InMemorySaver

@task
def double(n: int) -> int:
    return n * 2

@entrypoint(checkpointer=InMemorySaver())
def workflow(n: int) -> int:
    return double(n).result() + 1

config = {"configurable": {"thread_id": "functional"}}
print(workflow.invoke(3, config))      # 7
```

## Entrypoints and tasks

An entrypoint is a function the caller runs; a task is a unit of work it can await or fan out. Together
they express a workflow without declaring channels.

```mermaid
flowchart TB
    caller["caller"] --> entry["entrypoint<br/>def workflow(query)"]
    entry --> t1["task: fetch"]
    entry --> t2["task: fetch<br/>the second source"]
    t1 --> merge["await both"]
    t2 --> merge
    merge --> t3["task: summarise"]
    t3 --> result["return value"]
```

## When to use it

| | Graph API | Functional API |
|---|---|---|
| Control flow | Edges and routers | Python `if` / loops / calls |
| State | Shared channels with reducers | Values passed between functions |
| Checkpoint granularity | Per super-step | Per entrypoint run, with task results saved |
| Visualisation | `get_graph()` / Mermaid | None |

Both use the same runtime, checkpointer and store.

## Entrypoint

`@entrypoint(...)` turns a function into something with the compiled-graph surface: `invoke`,
`ainvoke`, `stream`, `astream`, `get_state`, `update_state`, `get_state_history`.

The entrypoint's arguments are the run input, and its return value is the run output. With a
checkpointer, each run writes a checkpoint, so the thread can be inspected and resumed.

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint
from langgraph_rs.checkpoint.memory import InMemorySaver

@entrypoint(checkpointer=InMemorySaver())
def counter(n: int) -> int:
    return n + 1

config = {"configurable": {"thread_id": "counter"}}
print(counter.invoke(1, config))          # 2
print(counter.get_state(config).values)   # 2
```

## Task

A `task` is a discrete unit of work. It starts when called and only blocks at `.result()`, so
independent tasks overlap:

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint, task

@task
def increment(n: int) -> int:
    return n + 1

@task
def double(n: int) -> int:
    return n * 2

@entrypoint()
def workflow(n: int) -> int:
    first, second = increment(n), double(n)   # both start before either result is awaited
    return first.result() + second.result()

print(workflow.invoke(3))                 # (3 + 1) + (3 * 2) = 10
```

With a checkpointer, completed task results are stored on the entrypoint checkpoint, so a resumed
thread skips work it already finished.

## Interrupts and resume

`interrupt()` works inside an entrypoint exactly as inside a node: the run pauses, the caller
receives `{"__interrupt__": [...]}`, and `Command(resume=...)` continues by re-running the function.

```python
import langgraph_rs as lg
from langgraph_rs.func import entrypoint
from langgraph_rs.checkpoint.memory import InMemorySaver

@entrypoint(checkpointer=InMemorySaver())
def approval(value: str) -> str:
    answer = lg.interrupt("approve?")
    return f"{value}:{answer}"

config = {"configurable": {"thread_id": "approval"}}
print(approval.invoke("x", config))
# {'__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}
print(approval.invoke(lg.Command(resume="yes"), config))   # x:yes
```

## Serialization

With a checkpointer configured, the entrypoint's input and output and every task's output must be
JSON-serializable — that is what makes resume and task-result reuse possible. Use dicts, lists,
strings, numbers and booleans.

## Streaming

`values` streaming yields the final value; `updates` streaming yields the task and entrypoint
results. Chunk shapes are close to but not identical to LangGraph's functional API — see
[Compatibility](../compatibility.md).

## Next steps

- [Async](async.md) — Await async nodes, run supersteps concurrently, and cancel safely
- [Cooperative stop](cooperative-stop.md) — Stop a run at a super-step boundary and keep what completed
- [Examples](../examples/index.md) — Twelve runnable examples covering the documented surface
