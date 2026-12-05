# Test

<p class="subtitle">Testing nodes, graphs, checkpoints, interrupts and failures.</p>

A graph is ordinary code: nodes are functions, `invoke` is deterministic for a deterministic graph, and a
checkpointer runs in memory. Most of a graph is therefore testable without a server, a model or a file, and
the cheap tests catch most of the mistakes.

## Three levels worth testing

A graph is testable at three levels, and the cheaper levels pay for themselves first.

<figure class="dg">
--8<-- "snippets/diagrams/test-levels.svg"
<figcaption><strong>Figure 1.</strong> The three levels of a graph test, from a node called as a plain function to a paused thread driven through a checkpointer, each with the cost it adds.</figcaption>
</figure>

A node test needs no graph and fails with the node's own traceback. A graph test needs the wiring and shows
that the edges reach the right place. A thread test needs a saver and a thread id and is the only level that
can show what a pause, a resume or a history read does. The three do not replace each other: a node test
cannot see a missing entry point, and a graph test cannot see a resume.

## A node is a function

A node receives the state and returns the channels it changes. Call it directly; nothing else is involved.

```python
def increment(state):
    return {"count": state["count"] + 1}


assert increment({"count": 1}) == {"count": 2}
assert increment({"count": 0}) == {"count": 1}
```

The same test in Rust constructs the state struct and calls the closure body, which is why the examples keep
node functions small and free of I/O.

## The graph end to end

`invoke` runs the graph from its entry point to the end and returns the final state. Two calls with the same
input produce the same output, and a second call starts from the same place.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile()
print(app.invoke({"count": 0}))      # {'count': 1}
print(app.invoke({"count": 0}))      # {'count': 1}
```

Two properties make this a test level of its own: the entry point and every edge are exercised, and the
returned state is the merged result rather than a node's return value, so a channel reducer is covered too.

## A paused thread

`InMemorySaver` keeps a thread in RAM, so a test can pause, inspect and resume without touching disk. Give
each test its own thread id, and the saver cannot leak state between tests.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-approval"}}

paused = app.invoke({"answer": None}, config)
assert paused["__interrupt__"][0].value == "approve?"
assert app.invoke(lg.Command(resume="yes"), config)["answer"] == "yes"
```

Three assertions cover the pause, its payload and the resume. A second test in the same style asserts the
history: one input checkpoint plus one checkpoint per super-step, which is three for a one-node graph.

```python
import langgraph_rs as lg

graph = lg.StateGraph({"count": "last_value"})
graph.add_node("increment", lambda state: {"count": state["count"] + 1})
graph.add_edge(lg.START, "increment")
graph.add_edge("increment", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "test-history"}}
app.invoke({"count": 0}, config)

rows = list(app.get_state_history(config))
print(len(rows))                       # 3
print(rows[-1].metadata["source"])     # input
```

## Failures are part of the contract

An error is part of the API, so assert its type and, where the message is stable, its text.

```python
import langgraph_rs as lg
from langgraph_rs.errors import InvalidUpdateError

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("a", lambda state: {"n": 1})
graph.add_node("b", lambda state: {"n": 2})
graph.add_edge(lg.START, "a")
graph.add_edge(lg.START, "b")
graph.add_edge("a", lg.END)
graph.add_edge("b", lg.END)

try:
    graph.compile().invoke({"n": 0})
except InvalidUpdateError as error:
    print("two writers, no reducer:", str(error)[:30])
```

A node that raises surfaces its own exception from `invoke` in Python, and the failing task is recorded on
the checkpoint, so a second assertion can read `get_state(config).tasks[0].error` after the first one has
been caught.

## Running the suites

| What | Command |
|---|---|
| The Python suite | `python -m unittest discover -s python/tests` |
| One Python module | `python -m unittest discover -s python/tests -p "test_errors.py"` |
| Core Rust tests | `cargo test --all-targets` |
| Doc-tests | `cargo test --doc` |
| Async tests | `cargo test --all-targets --features async` |
| Persistence tests | `cargo test --all-targets --features "async sqlite redis postgres msgpack"` |

The Python suite imports the assembled package, so `PYTHONPATH` points at `target/python` first:

```python
import os
import sys

sys.path.insert(0, os.path.join("target", "python"))

import langgraph_rs as lg       # noqa: E402

print(lg.__name__, lg.START, lg.END)
```

CI runs the same commands as separate jobs: `fmt + clippy`, `tests (core)`, `tests (async)`,
`tests (persistence)`, `python bindings`, the wheel job on Python 3.12 and 3.14, and a docs job. The
persistence job starts Redis and Postgres service containers and passes their URLs in `REDIS_URL` and
`POSTGRES_URL`.

## Writing a deterministic test

The graph is deterministic when its nodes are. Three substitutions remove the usual sources of drift.

- Replace a model call with a function that returns a fixed message.
- Replace a tool with a plain function; `ToolNode` accepts any callable with the tool's signature.
- Replace a sleep with `interrupt()`, which pauses at a known point instead of after a wall-clock delay.

```python
import langgraph_rs as lg


def reply(text):
    def model(state):
        return {"messages": [{"role": "assistant", "content": text}]}

    return model


graph = lg.StateGraph({"messages": "messages"})
graph.add_node("model", reply("fixed reply"))
graph.add_edge(lg.START, "model")
graph.add_edge("model", lg.END)

app = graph.compile()
assert app.invoke({"messages": []})["messages"][0].content == "fixed reply"
assert app.invoke({"messages": []})["messages"][0].content == "fixed reply"
```

Rust tests use the same shape and are ordinary `#[test]` functions; the async ones need the `async` feature.
The excerpt below is `tests/timeout.rs`, which asserts on the error text rather than on an internal flag.

```rust
// Verbatim from tests/timeout.rs (requires the `async` feature).
#![cfg(feature = "async")]

use langgraph_rs::tokio_runtime::AsyncStateGraph;
use langgraph_rs::{NodeOutput, RunConfig, State, StateSchema, TimeoutPolicy};
use std::time::Duration;

#[derive(Clone, Default, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct TState {
    value: i64,
}
impl State for TState {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

#[tokio::test]
async fn async_timeout_fires() {
    let graph = AsyncStateGraph::<TState>::new()
        .add_node_with_timeout(
            "slow",
            TimeoutPolicy::new().with_run_timeout(Duration::from_millis(10)),
            |_state: TState, _ctx| async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(NodeOutput::new().set("value", 1))
            },
        )
        .set_entry_point("slow")
        .set_finish_point("slow")
        .compile()
        .unwrap();
    let error = graph
        .run(&TState::default(), &RunConfig::new())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
}
```

## Common pitfalls

| Trap | What happens | Fix |
|---|---|---|
| One shared thread id across tests | A later test resumes the previous one's pause | A fresh `thread_id` per test |
| Asserting on a whole state dict | A new channel breaks every test | Assert on the channels the test owns |
| A sleep instead of a pause | The test is slow and flaky | Use `interrupt()` |
| A real model in a unit test | Cost, latency and non-determinism | Inject a fixed reply function |
| Testing only the happy path | The failure contract is untested | Assert the exception type and the checkpoint record |
| Forgetting the checkpointer | `next` and history are empty | Compile with `InMemorySaver()` in the test |

## Next steps

- [Run a local server](local-server.md) — Exposing a compiled graph over HTTP without a built-in server
- [Deployment](deployment.md) — Building and distributing the native extension
- [Observability](observability.md) — Stream modes, checkpoint history and per-node records in Rust
