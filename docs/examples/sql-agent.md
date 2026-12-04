# Build a query agent

<p class="subtitle">The agent loop where the model writes a query instead of searching.</p>

A query agent answers questions by writing a query instead of searching text. The graph is the same
agent loop; only the tool differs.

The executor below is a plain function over a dictionary, so the program runs without a database. A
real backend keeps the signature and the graph is unchanged.

## The graph

```mermaid
flowchart LR
    start(["START"]) --> model["model"]
    model --> need{"asked for a query?"}
    need -- yes --> run["run_query<br/>the query tool"]
    run --> model
    need -- no --> finish(["END"])
```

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
    """Stand-in for a model that writes a query, then reports the result."""
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[{
            "name": "run_query", "args": {"table": "users", "where": "plan=pro"}, "id": "c1",
        }])]}
    rows = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"{rows[0]}")]}


def run_query(table: str, where: str = "") -> str:
    """Execute a lookup against the in-memory table."""
    rows = TABLES.get(table, [])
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
print([message.type for message in out["messages"]])     # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)                        # 1 row(s): Ada
```

## Why the shape is this shape

- **The tool owns the backend.** `run_query` is the only function that knows about tables, so swapping
  the dictionary for a driver touches nothing else.
- **Failures are tool errors.** A rejected query raises inside the tool; `ToolNode` reports it as a
  `ToolMessage` with `status="error"`, which the model can read and react to.
- **The loop is bounded.** Every path returns to `model`, and the recursion limit stops a runaway
  retry loop.

## Swapping in a real database

A driver-backed executor keeps the signature and adds parameter binding:

```python
def run_query(table: str, where: str = "") -> str:
    sql = f"SELECT name FROM {table}"
    params: tuple = ()
    if where:
        key, _, value = where.partition("=")
        sql += f" WHERE {key} = %s"
        params = (value,)
    with connect(DATABASE_URL) as connection:          # your driver
        rows = connection.execute(sql, params).fetchall()
    return f"{len(rows)} row(s): " + ", ".join(row[0] for row in rows)
```

Two rules apply once a real database is behind the tool: bind parameters instead of interpolating
values, and open the connection inside the tool so a retry does not reuse a broken handle
([Fault tolerance](../guides/fault-tolerance.md)).

## Next steps

- [Case studies](../case-studies.md) — Six runnable programs and the guide behind each
- [LangGraph comparison](../comparison/index.md) — The same programs written against `langgraph` and `langgraph_rs`
- [Compatibility](../compatibility.md) — The migration path and the behavioural differences that remain
