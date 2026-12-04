# 构建查询 agent

<p class="subtitle">由模型编写查询、而不是检索文本的 agent 循环。</p>

查询 agent 通过编写查询来回答问题，而不是检索文本。图还是同一个 agent 循环，只有工具不同。

下面的执行器是作用于字典的普通函数，所以程序不需要数据库就能跑。真实后端保持同样的签名，图不变。

## 图

```mermaid
flowchart LR
    start(["START"]) --> model["model"]
    model --> need{"要求查询吗"}
    need -- 是 --> run["run_query<br/>查询工具"]
    run --> model
    need -- 否 --> finish(["END"])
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
    """会写查询的模型替身：先查一次，再汇报结果。"""
    answered = any(message.type == "tool" for message in state["messages"])
    if not answered:
        return {"messages": [AIMessage(content="", tool_calls=[{
            "name": "run_query", "args": {"table": "users", "where": "plan=pro"}, "id": "c1",
        }])]}
    rows = [message.content for message in state["messages"] if message.type == "tool"]
    return {"messages": [AIMessage(content=f"{rows[0]}")]}


def run_query(table: str, where: str = "") -> str:
    """在内存表上执行一次查询。"""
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

out = graph.compile().invoke({"messages": [("user", "哪些用户是 pro 套餐？")]})
print([message.type for message in out["messages"]])     # ['human', 'ai', 'tool', 'ai']
print(out["messages"][-1].content)                        # 1 row(s): Ada
```

## 为什么是这个形状

- **工具独占后端。** 只有 `run_query` 知道表结构，把字典换成驱动不需要动别处。
- **失败就是工具错误。** 被拒绝的查询在工具内抛错；`ToolNode` 把它报成 `status="error"` 的 `ToolMessage`，
  模型能读到并作出反应。
- **循环有边界。** 每条路径都回到 `model`，递归上限阻止失控的重试循环。

## 换成真实数据库

由驱动执行的版本保持签名，并加上参数绑定：

```python
def run_query(table: str, where: str = "") -> str:
    sql = f"SELECT name FROM {table}"
    params: tuple = ()
    if where:
        key, _, value = where.partition("=")
        sql += f" WHERE {key} = %s"
        params = (value,)
    with connect(DATABASE_URL) as connection:          # 你的驱动
        rows = connection.execute(sql, params).fetchall()
    return f"{len(rows)} row(s): " + ", ".join(row[0] for row in rows)
```

一旦工具背后是真实数据库，有两条规则：用参数绑定而不是拼接值；在工具内部打开连接，这样重试不会复用已经坏掉的
句柄（见[容错](../guides/fault-tolerance.md)）。

## 下一步

- [案例](../case-studies.md) — 六个可运行程序，以及各自背后的指南
- [与 LangGraph 对照](../comparison/index.md) — 同一批程序分别用 `langgraph` 与 `langgraph_rs` 写一遍
- [架构](../architecture.md) — 模块地图、superstep 算法与检查点模型
