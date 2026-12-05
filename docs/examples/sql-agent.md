# Build a query agent

<p class="subtitle">The agent loop where the model writes a query instead of searching.</p>

A query agent answers questions by writing a query against structured data instead of searching text.
The graph is the same agent loop as the retrieval page; only the tool changes. The model chooses
between calling the query tool and answering, and the loop ends when it answers.

## The problem

Answer "which users are on the pro plan" from an in-process table. The executor accepts a table name
and a filter, applies them, and returns a sentence the model can quote. A real database swaps the body
of one function and leaves the graph alone.

<figure class="dg">
--8<-- "snippets/diagrams/ex-sql-agent-loop.svg"
<figcaption><strong>Figure 1.</strong> The model writes a tool call, <code>run_query</code> reads the in-process tables, the tool message returns to the model, and the run ends when the model stops calling the tool.</figcaption>
</figure>

The tool owns the backend. That is the whole design decision on this page: table names, filters and
error handling live inside `run_query`, so the graph, the router and the prompt stay the same when the
dictionary becomes a driver.

## The program

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages

TABLES = {
    "users": [
        {"id": 1, "name": "Ada", "plan": "pro"},
        {"id": 2, "name": "Grace", "plan": "free"},
    ]
}


def model(state):
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[
            {"name": "run_query", "args": {"table": "users", "where": "plan=pro"}, "id": "c1"},
        ])]}
    rows = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=rows[0])]}


def run_query(table: str, where: str = "") -> str:
    """Execute a lookup against the in-memory table."""
    rows = TABLES.get(table, [])
    if not rows:
        raise ValueError(f"unknown table {table}")
    if where:
        key, _, value = where.partition("=")
        rows = [row for row in rows if str(row.get(key)) == value]
    return f"{len(rows)} row(s): " + ", ".join(row["name"] for row in rows)


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("run_query", lg.prebuilt.ToolNode([run_query]))
graph.add_edge(lg.START, "model")
graph.add_conditional_edges(
    "model", lambda state: "run_query" if state["messages"][-1].tool_calls else lg.END
)
graph.add_edge("run_query", "model")

out = graph.compile().invoke({"messages": [("user", "which users are on the pro plan?")]})
print([message.type for message in out["messages"]])
print(out["messages"][-1].content)
```

```text
['human', 'ai', 'tool', 'ai']
1 row(s): Ada
```

The model turn carries `tool_calls` with a plain JSON argument object, which `ToolNode` unpacks into the
keyword arguments of `run_query`. The tool returns a string, the tool message carries it, and the
second model call quotes it as the answer.

## The loop step by step

| Super-step | Node | Decides | Writes |
|---|---|---|---|
| 1 | `model` | A query is needed for this question | `AIMessage` with one `tool_call` |
| 1 | router on `model` | The message has a tool call | Routes to `run_query` |
| 2 | `run_query` | The filter selects one row | `ToolMessage` with `1 row(s): Ada` |
| 3 | `model` | The tool answered, so reply | `AIMessage` with the sentence |
| 3 | router on `model` | No tool call | `END` |

Two stopping conditions exist and they are not the same. The router stops the loop when the model stops
asking for tools; the recursion limit stops a model that never does. The first is the design; the second
is the guard.

## When a query fails

A tool that raises does not fail gracefully by default: the exception reaches the caller of `invoke`.
Building the node with `handle_tool_errors=True` turns the failure into a tool message instead, which
the model can read on its next turn.

```python
import langgraph_rs as lg
from langchain_core.messages import AIMessage
from langgraph_rs.graph.message import add_messages


def run_query(table: str) -> str:
    """Execute a lookup against the in-memory table."""
    raise ValueError(f"unknown table {table}")


def model(state):
    return {"messages": [AIMessage(content="", tool_calls=[
        {"name": "run_query", "args": {"table": "orders"}, "id": "c1"},
    ])]}


graph = lg.StateGraph({"messages": add_messages})
graph.add_node("model", model)
graph.add_node("run_query", lg.prebuilt.ToolNode([run_query], handle_tool_errors=True))
graph.add_edge(lg.START, "model")
graph.add_edge("model", "run_query")
graph.add_edge("run_query", lg.END)

out = graph.compile().invoke({"messages": [("user", "list orders")]})
failed = out["messages"][-1]
print(failed.type, failed.status)
print(failed.content)
```

```text
tool error
Error: ValueError('unknown table orders')
 Please fix your mistakes.
```

The node still writes a `tool` message, so a loop that routes back to the model from the tool node gives
the model a chance to correct the table name. A rejected query therefore becomes a turn in the
conversation rather than a dead run.

## The same graph in Rust

The native tool receives the call arguments as one `Value` and returns a `Value`, so the table lookup is
the same code with explicit parsing.

```rust
// examples/tools/native_demo.rs — the tool side of the loop against the native API.
use langgraph_rs::prebuilt::{ToolDefinition, ToolNode};
use langgraph_rs::{JsonState, RunConfig, START, StateGraph, StateSchema, reducers};

fn schema() -> StateSchema {
    StateSchema::dynamic()
        .with_reducer("messages", reducers::messages())
        .last_value("user")
}

fn build() -> langgraph_rs::CompiledGraph<JsonState> {
    let tools = ToolNode::new([ToolDefinition::new("add", |args: Value| {
        let a = args.get("a").and_then(Value::as_i64).unwrap_or_default();
        let b = args.get("b").and_then(Value::as_i64).unwrap_or_default();
        Ok(json!((a + b).to_string()))
    })]);
    StateGraph::<JsonState>::with_schema(schema())
        .add_node("tools", move |state: &JsonState| tools.execute(state))
        .add_edge(START, "tools")
        .set_finish_point("tools")
        .compile()
        .expect("graph compiles")
}
```

The example's tool is `add` rather than `run_query`; the shape is what transfers. `reducers::messages()`
is the native `add_messages`, and `ToolNode::execute` appends the tool message to that channel.

## Why the shape is this shape

- **The tool owns the backend.** `run_query` is the only function that knows about tables, so replacing
  the dictionary with a driver touches nothing else in the program.
- **Errors are turns.** With `handle_tool_errors=True`, a rejected query becomes a tool message and the
  model can retry with a better guess; without it, the run ends.
- **The loop is bounded.** Every path returns to `model`, and the recursion limit stops a runaway retry
  loop that never accepts an answer.

Two rules apply once a real database sits behind the tool: bind parameters instead of interpolating
values into a statement, and open the connection inside the tool so a retried call does not reuse a
broken handle.

## Common pitfalls

| Mistake | What happens | Fix |
|---|---|---|
| A tool that raises and no error policy | The exception reaches the caller of `invoke` | Build the node with `handle_tool_errors=True`, or catch inside the tool |
| Interpolating values into a statement | The query is open to injection and to quoting bugs | Bind parameters |
| Opening the connection at import time | A retry reuses a broken handle | Open it inside the tool |
| A model stub that always calls the tool | The loop runs to the recursion limit | Answer once a tool message exists |
| Mixing the table name into the filter string | The tool cannot validate the table | Pass the table and the filter as separate arguments |
| Returning rows as objects | The message content becomes their string form | Render the answer inside the tool |

## Next steps

- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
- [LangGraph comparison](../comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
- [Compatibility](../compatibility.md) — The migration path and the behavioural differences that remain
