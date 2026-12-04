# 配置节点

<p class="subtitle">运行时上下文、重试、超时、错误处理与缓存。</p>

节点是一个函数，但也可以携带运行时策略：重试、超时、错误处理与缓存策略。它们都在注册节点的地方声明。

## 一次节点调用会经过什么

注册节点时给的选项包在调用外面：命中缓存就短路，重试策略会重复调用，超时限制它的时长，错误处理替代最终的失败。

```mermaid
flowchart LR
    task["被调度的任务"] --> cache{"命中缓存吗"}
    cache -- 命中 --> done["使用缓存的写入"]
    cache -- 未命中 --> attempt["执行节点"]
    attempt --> timeout{"超时了吗"}
    timeout -- 是 --> retry{"重试策略<br/>还允许一次吗"}
    timeout -- 否 --> result{"抛错了吗"}
    result -- 没有 --> done
    result -- 有 --> retry
    retry -- 允许 --> attempt
    retry -- 不允许 --> handler{"有错误处理吗"}
    handler -- 有 --> handled["由处理函数写入"]
    handler -- 没有 --> abort["运行中止"]
```

## 运行时上下文

第二个参数接收运行上下文，节点因此不需要全局变量：

```python
import langgraph_rs as lg

def node(state, runtime):
    runtime.heartbeat()                       # 刷新该节点的超时计时
    return {"value": state.get("value", 0) + 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("node", node)
graph.add_edge(lg.START, "node")
graph.add_edge("node", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

上下文提供 `context`、`store`、`control`（协作式停止）、`namespace`、`heartbeat()` 以及
`execution_info`（由追踪/服务层填充时才有）。

## 重试

`retry_policy=` 接收一个 `RetryPolicy`：`max_attempts`、`initial_interval`、`backoff_factor`、
`max_interval`、`jitter` 与 `retry_on`。

```python
import langgraph_rs as lg

calls = {"n": 0}

def flaky(state):
    calls["n"] += 1
    if calls["n"] < 3:
        raise RuntimeError("boom")
    return {"n": calls["n"]}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("flaky", flaky, retry_policy=lg.RetryPolicy(
    max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)
))
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}))          # {'n': 3}
```

不指定 `retry_on` 时**不会**重试（LangGraph 的行为相同）：重试是按异常类型显式开启的。

## 超时

`timeout=` 接受秒数、`timedelta` 或 `TimeoutPolicy(run_timeout=..., idle_timeout=...)`。
!!! warning "超时只对异步节点有效"

    同步节点跑在无法中断的工作线程上，因此 `compile()` 会直接拒绝这种组合，而不是悄悄把任务丢在一边。

```python
import asyncio
import langgraph_rs as lg
from langgraph_rs.errors import NodeTimeoutError

async def slow(state):
    await asyncio.sleep(0.2)
    return {"value": 1}

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", slow, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    asyncio.run(graph.compile().ainvoke({"value": 0}))
except NodeTimeoutError as exc:             # 该节点的运行超时
    print(type(exc).__name__)
```

## 错误处理

`error_handler=` 为该节点注册兜底。节点永久失败时，handler 带着状态运行，其返回值替换失败节点的写入，
分支从 handler 继续。

```python
import langgraph_rs as lg

def boom(state):
    raise RuntimeError("nope")

def handle(state):
    return {"status": "handled"}

graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=handle)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))  # {'status': 'handled'}
```

handler 内可以用 `last_error()` 拿到失败详情（节点、消息、尝试次数）。整图级别的路由也可以用
`add_error_edge(<节点>, <handler>)`。

## 缓存

`cache_policy=` 配合 `compile(cache=...)`，相同输入直接复用节点上一次的输出：

```python
import langgraph_rs as lg

seen = {"n": 0}

def slow(state):
    seen["n"] += 1
    return {"n": state["n"] + 1}

graph = lg.StateGraph({"n": "last_value"})
graph.add_node("slow", slow, cache_policy=lg.CachePolicy(ttl=60))
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

app = graph.compile(cache=lg.InMemoryCache())
print(app.invoke({"n": 0}), seen["n"])           # {'n': 1} 1
print(app.invoke({"n": 0}), seen["n"])           # {'n': 1} 1 —— 命中缓存
```

`CachePolicy(ttl=...)` 设置存活时间；默认 key（节点名 + 状态）不够精确时可以传自定义 key 函数。

## 下一步

- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
- [用 Graph API 思考](../thinking-in-graph-api.md) — 决定一张图可读性的五个选择
- [Functional API](../functional-api.md) — 用持久化、中断与流式能力包装普通函数
