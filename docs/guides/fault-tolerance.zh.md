# 容错

<p class="subtitle">节点失败时的重试、超时与错误处理。</p>

节点可能失败、卡住，甚至拖垮进程。三种机制覆盖这些情况：**重试**处理瞬时错误，**超时**处理卡住，
**错误处理**为无法恢复的失败提供兜底。

## 节点失败时会发生什么

失败只走一条路径：策略允许就重试，之后交给节点的错误处理，再不然整个运行中止。中断永远不算失败。

```mermaid
flowchart TB
    invoke["节点调用"] --> ok{"抛错了吗"}
    ok -- 没有 --> done["写入结果"]
    ok -- 有 --> policy{"重试策略<br/>匹配吗"}
    policy -- 匹配，还有次数 --> invoke
    policy -- 不匹配 --> handler{"有错误处理吗"}
    handler -- 有 --> handled["由处理函数写入<br/>代替节点"]
    handler -- 没有 --> abort["运行中止<br/>Error::Node"]
    ok -.->|中断| paused["运行暂停，<br/>从不重试"]
```

被重试的节点必须是幂等的：失败那一次已经产生的副作用不会回滚。

## 重试

重试策略按异常类型显式开启：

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

`RetryPolicy` 的字段：`max_attempts`、`initial_interval`、`backoff_factor`、`max_interval`、`jitter`
与 `retry_on`。不写 `retry_on` 就不会重试 —— 与 LangGraph 一致 —— 因此需要列出要吸收的异常类型。
中断永远不会被重试。

## 超时

超时适用于**异步**节点，因为异步运行可以在 await 点被取消：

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
except NodeTimeoutError as exc:
    print(type(exc).__name__)
```

同步节点跑在无法中断的工作线程上，因此 `compile()` 会拒绝给同步节点配超时，而不是悄悄丢弃工作。
`TimeoutPolicy(run_timeout=..., idle_timeout=...)` 区分两种语义（整节点耗时、距上次 `heartbeat()` 的时间）。

## 错误处理

`error_handler=` 把永久失败变成正常的一步：handler 带着状态运行，其返回值替换失败节点的写入。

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

handler 内 `last_error()` 返回 `{node, message, attempts}`。多个节点共用一个 handler 时，用
`add_error_edge(node, handler)` 做整图路由。

## 失败对运行的影响

| 失败发生的位置 | 结果 |
|---|---|
| 重试后成功 | 运行继续；`NodeExecution` 记录尝试次数 |
| 重试后仍失败 | 节点失败：有 handler 就跑 handler，否则以 `Error::Node` 中止 |
| 超时（异步） | 同一路径上抛 `NodeTimeoutError` |
| 中断 | 不算失败：运行暂停，可以恢复 |

配了 checkpointer 时，失败前已提交的内容都留在线程上，之后再次运行会从最后一个完成的 super-step 继续，
而不是从头开始。这也是"可能被重试的节点，副作用必须幂等"的原因。

## 持久化强度与崩溃

`durability` 决定进程崩溃时能保住多少：`"sync"` 每个 super-step 都写（默认）、`"async"` 后台写、可能丢
最新一步、`"exit"` 只在结束时写。详见 [Checkpointers](persistence/checkpointers.md)。

## 下一步

- [协作式停止](cooperative-stop.md) — 在 super-step 边界停手，保留已完成的工作
- [流式输出](streaming.md) — 流式输出状态更新、自定义事件、模型 token 与工具调用
- [事件流](event-streaming.md) — 用类型化投影替代原始数据块的运行对象
