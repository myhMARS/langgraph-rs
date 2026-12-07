# 配置节点

<p class="subtitle">运行时上下文、重试、超时、错误处理与缓存。</p>

节点是一个函数，而注册它的同时也在声明围绕这个函数的策略：失败重试几次、单次尝试可以运行多久、最后一次
失败之后怎么办、结果能否复用。这些都在注册节点的地方声明，因此图是描述运维行为的唯一位置。

## 一次节点调用会经过什么

每个被调度的任务在写入合并之前都经过同一条流水线，其中每一站都可能提前结束这次调用。

<figure class="dg">
--8<-- "snippets/diagrams/nodes-failure-path.zh.svg"
<figcaption><strong>图 1。</strong>一次节点尝试：命中缓存直接短路，抛出的错误进入重试判断，允许重试则重新尝试，永久失败交给错误处理节点或中止运行。</figcaption>
</figure>

这张图是一条判断链。缓存最先被查询，因为命中时既不需要运行节点，也不需要动它的重试预算。未命中就运行一次
节点；错误（包括超时）成为失败记录，由重试策略决定是否允许再试。策略拒绝时，如果节点配了错误边，控制权
在下一个 super-step 交给处理节点；没有错误边则运行中止，失败返回给调用方。

由此有两个性质。缓存位于重试循环之外，所以缓存结果永远不会被重试；处理节点位于整个循环之外，所以它看到
的是最终失败，而不是某次中间尝试。

## 节点契约

节点接收状态的只读视图，返回它希望应用的写入。它从不修改状态、从不返回整个状态，也从不决定自己何时运行。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value", "trace": "append"})
graph.add_node("first", lambda state: {"value": state["value"] + 1, "trace": ["first"]})
graph.add_node("noop", lambda state: {})
graph.add_node("last", lambda state: {"trace": ["last"]})
graph.add_edge(lg.START, "first")
graph.add_edge("first", "noop")
graph.add_edge("noop", "last")
graph.add_edge("last", lg.END)

print(graph.compile().invoke({"value": 0, "trace": []}))
```

返回空映射就是惯用的空操作：节点运行过了，但没有写入任何东西。返回值是"通道到值"的映射，每个键都要过
该通道的 reducer，所以节点无法决定自己这次写入是替换还是追加；那属于通道的决定。

Rust 里同样的契约是 `Fn(&S) -> Result<NodeOutput>`，写入用 `NodeOutput::new().set("value", ...)`
构建。`set` 接受任何可序列化的值，序列化失败会 panic；`try_set` 改为返回错误，库代码里应当用它。

### generator 节点

生成器函数也可以注册为节点。它 yield 出的值按 LangGraph 的规则折叠：能相加的用 `+` 累加，不能相加的替换
掉当前值。映射不能与映射相加，所以**节点 yield 的最后一个映射就是节点的输出** —— yield 之后 `return` 的值
会被忽略。

```python
import langgraph_rs as lg


def draft(state):
    yield {"trace": ["drafting"]}
    yield {"value": state["value"] + 1, "trace": ["drafted"]}


graph = lg.StateGraph({"value": "last_value", "trace": "append"})
graph.add_node("draft", draft)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", lg.END)

print(graph.compile().invoke({"value": 0, "trace": []}))
# {'trace': ['drafted'], 'value': 1}
```

中间的 yield 不会进入状态：它们在节点运行时被流式发出，引擎只保留折叠后的结果，与 LangGraph 一致。
`async def node(...): yield ...` 同样可用，走 `ainvoke` 或 `astream`。如果进度本身不该进状态，
`get_stream_writer()` 是更直接的通道。

## 运行时上下文与 `RunConfig`

除了状态还需要别的东西的节点接受第二个参数：这次调用的运行时上下文。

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

上下文携带 store、协作式停止控制、当前图的命名空间、调用方提供的 context 值，以及追踪层填写的执行信息。
它存在的原因是节点不必借助全局变量就能拿到这些服务。

Rust 里同样的信息通过 `RunConfig` 与运行期助手取得：

| 需求 | Python | Rust |
|---|---|---|
| 调用方上下文 | `runtime.context` | `RunConfig::with_context(value)`、`current_context()` |
| 长期记忆 | `runtime.store` | `RunConfig::with_store(...)`、`get_store()` |
| 协作式停止 | `runtime.control` | `RunConfig::with_control(...)`、`RunControl::request_drain` |
| 保活 | `runtime.heartbeat()` | `RunControl` 加异步执行器的空闲看门狗 |
| 线程与步号 | `runtime.namespace` | `get_config()`、`CompiledGraph::get_state(thread)` |

`RunConfig` 还携带 `thread_id`、`checkpoint_ns`、`recursion_limit`、`max_concurrency`、`durability`、
`tags`、`metadata` 与 `configurable`，它是按次生效的：在这里设置的值只影响一次调用，不改变已编译的图。

## 重试与退避

重试策略决定节点有几次尝试机会，以及引擎在两次之间等多久。

```python
import langgraph_rs as lg

calls = {"n": 0}


def flaky(state):
    calls["n"] += 1
    if calls["n"] < 3:
        raise RuntimeError("boom")
    return {"n": calls["n"]}


graph = lg.StateGraph({"n": "last_value"})
graph.add_node(
    "flaky",
    flaky,
    retry_policy=lg.RetryPolicy(
        max_attempts=3,
        initial_interval=0.001,
        retry_on=(RuntimeError,),
    ),
)
graph.add_edge(lg.START, "flaky")
graph.add_edge("flaky", lg.END)

print(graph.compile().invoke({"n": 0}), calls)      # {'n': 3} {'n': 3}
```

`max_attempts` 把第一次执行算进去，所以三表示一次调用加两次重试。两种语言的参数一致：初始间隔、倍率、
上限，以及把退避确定性地缩短（而不是随机）的 jitter 比例。

| 参数 | Python | Rust | 含义 |
|---|---|---|---|
| 尝试次数 | `max_attempts` | `max_attempts` | 总尝试次数，含第一次 |
| 首次等待 | `initial_interval` | `initial_backoff` | 第二次尝试前的等待 |
| 增长 | `backoff_factor` | `multiplier` | 每次失败后乘上的系数 |
| 上限 | `max_interval` | `max_backoff` | 等待时长的上限 |
| 抖动 | `jitter` | `jitter` | 允许扣掉的等待比例 |
| 判定 | `retry_on` | `retry_on` / `condition` | 哪些失败可重试 |

判定条件是最容易出错的地方。没有判定条件时，两个库都采用 LangGraph 的 `default_retry_on`：消息里带连接
问题的错误会重试，常见的编程错误（`RuntimeError`、`ValueError`、`TypeError` 等）不会。

```python
import langgraph_rs as lg

attempts = {"n": 0}


def network(state):
    attempts["n"] += 1
    raise RuntimeError("ConnectionError: reset by peer")


graph = lg.StateGraph({"n": "last_value"})
graph.add_node("network", network, retry_policy=lg.RetryPolicy(max_attempts=3, initial_interval=0.001))
graph.add_edge(lg.START, "network")
graph.add_edge("network", lg.END)

try:
    graph.compile().invoke({"n": 0})
except RuntimeError:
    print("attempts:", attempts["n"])       # 3：连接类错误默认可重试
```

Rust 里的判定列表是一组与错误消息匹配的子串，可调用形式是 `condition` 字段：
`policy.condition = Some(Arc::new(|message| message.contains("429")))`。它没有构建器方法，纯 Rust
调用方直接给字段赋值。

## 超时

超时限制单次尝试。`run_timeout` 会被强制执行；`idle_timeout` 被接受并保存，但阻塞式引擎不执行它，因为
节点调用进行中它无法观察进度。

!!! warning "Python 里的同步节点无法超时"
    阻塞的 Python 函数占用的线程无法被解释器取消，因此 Python 绑定在 `compile()` 阶段就拒绝给同步节点
    配超时，错误为 `Node timeouts are only supported for async nodes because sync Python execution
    cannot be safely cancelled in-process.`。Rust 引擎对阻塞节点确实会执行 `run_timeout`：把这次
    尝试放到辅助线程上，超时后放弃它。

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
except NodeTimeoutError as error:
    print(type(error).__name__, "->", str(error).splitlines()[0])
```

同一条规则的另一面——同步节点配超时在编译期就失败，什么都还没运行：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("slow", lambda state: {"value": 1}, timeout=0.05)
graph.add_edge(lg.START, "slow")
graph.add_edge("slow", lg.END)

try:
    graph.compile()
except ValueError as error:
    print(str(error))       # Node timeouts are only supported for async nodes …
```

`timeout` 接受秒数、`timedelta` 或 `TimeoutPolicy(run_timeout=..., idle_timeout=...)`。Rust 里的策略是
`TimeoutPolicy::new().with_run_timeout(duration)`，用 `add_node_with_timeout` 或 `set_timeout` 挂上，
`Send::with_timeout` 可以为单个任务覆盖它。

## 错误处理

错误处理节点在另一个节点永久失败之后运行，让可恢复的失败不再中止整个运行。

```python
import langgraph_rs as lg


def boom(state):
    raise RuntimeError("upstream unavailable")


def handle(state):
    return {"status": "degraded"}


graph = lg.StateGraph({"status": "last_value"})
graph.add_node("boom", boom, error_handler=handle)
graph.add_edge(lg.START, "boom")
graph.add_edge("boom", lg.END)

print(graph.compile().invoke({"status": "ok"}))     # {'status': 'degraded'}
```

处理节点收到的是最后一个成功 super-step 之后的状态，它的返回值就是图保留的内容；失败节点的部分写入不会
生效。处理节点在下一个 super-step 运行，因此它是一个普通节点，有自己的重试、超时与缓存策略。

Rust 用两种形式表达同一件事。`add_error_edge(from, handler)` 把某个节点的永久失败路由到处理节点，处理
节点可以用 `last_error()` 读到结构化失败，返回 `NodeFailure { node, message, attempts }`，显示形式是
``node `x` failed after 3 attempt(s): …``。Python 绑定有按节点的 `error_handler=` 参数，但没有
`last_error()` 的等价物，所以 Python 的处理节点只能看到状态。

## 缓存

缓存策略在输入相同时复用节点上一次的输出，而不是再运行一次。

```python
import langgraph_rs as lg

runs = {"n": 0}


def expensive(state):
    runs["n"] += 1
    return {"n": state["n"] + 1}


graph = lg.StateGraph({"n": "last_value"})
graph.add_node("expensive", expensive, cache_policy=lg.CachePolicy(ttl=60))
graph.add_edge(lg.START, "expensive")
graph.add_edge("expensive", lg.END)

app = graph.compile(cache=lg.InMemoryCache())
print(app.invoke({"n": 0}), runs["n"])      # {'n': 1} 1
print(app.invoke({"n": 0}), runs["n"])      # {'n': 1} 1 —— 第二次命中缓存
```

默认键是节点名加上序列化后的节点输入，所以两次输入相同的运行会故意命中同一条缓存。该键太粗时可以设置存活
时间与自定义键函数。中断与失败永远不会被缓存：暂停过或抛过错的节点没有可缓存的输出。

Rust 的接法是构建器上的 `with_cache(Arc<dyn NodeCache>)` 配合 `set_cache(node, policy)`；后端有
`InMemoryCache`、`SqliteCache`、`RedisCache` 与 `PostgresCache`。

## 元数据与目标白名单

元数据是挂在节点上的自由数据，供工具读取；目标列表则是节点可以跳转到的静态白名单。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("cleanup", lambda state: {"value": 1}, metadata={"owner": "ops", "tier": "housekeeping"})
graph.add_edge(lg.START, "cleanup")
graph.add_edge("cleanup", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

元数据不改变执行：它存在节点上，在 Rust 里通过 `node_metadata_for(node)` 读回。目标白名单是强制的——
`add_node_with_destinations(name, destinations, node)` 或 `set_destinations(name, destinations)` 限定
节点可以路由到哪里，把写错的 `goto` 变成编译期失败，而不是一次走进无关分支的运行。

还有两个开关是 Rust 独有的。`add_node_deferred`（或 `set_deferred(name)`）标记一个只在 super-step 的
所有常规任务结束之后才运行的节点，摘要类节点因此不占关键路径。`add_node_with_input_schema(name, schema,
node)` 保存一份描述节点期望输入的 JSON schema，但不改变节点实际收到的东西。

## 哪种情况用哪个开关

| 症状 | 选项 | 作用域 |
|---|---|---|
| 偶发的网络或限流错误 | 带判定条件的重试策略 | 每节点、每次尝试 |
| 单次尝试运行过久 | `run_timeout` | 每节点或每个 `Send` |
| 图可以吸收的已知失败 | 错误处理节点或错误边 | 每节点 |
| 节点持续失败而运行必须停下 | 不用额外配置——默认行为 | 每次运行 |
| 每次运行都重算同一份输入 | 缓存策略加缓存后端 | 每节点 |
| 节点只允许到达特定节点 | 目标白名单 | 每节点 |
| 节点必须在其他任务之后运行 | `add_node_deferred` | 每节点 |
| 一份不属于状态的值 | `RunConfig` 上的 context | 每次运行 |

## 同样的选项在 Rust 里

Rust 保持"节点上声明什么、运行上声明什么"的划分。节点侧是构建器，运行侧是 `RunConfig`：

```rust
// examples/quickstart/docs_snippet.rs — 节点、它的写入与运行配置。
use langgraph_rs::{NodeOutput, Route, RunConfig, State, StateGraph, StateSchema};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Counter {
    value: i64,
}

impl State for Counter {
    fn schema() -> StateSchema {
        StateSchema::new().last_value("value")
    }
}

fn main() {
    let graph = StateGraph::<Counter>::new()
        .add_node("increment", |state: &Counter| {
            Ok(NodeOutput::new().set("value", state.value + 1))
        })
        .set_entry_point("increment")
        .add_conditional_edges("increment", |state: &Counter| {
            Ok(if state.value < 3 {
                Route::node("increment")
            } else {
                Route::end()
            })
        })
        .compile()
        .unwrap();

    let output = graph
        .invoke(&Counter::default(), &RunConfig::new())
        .unwrap();
    assert_eq!(output.value, 3);
}
```

节点策略方法是该构建器上的追加项：`add_node_with_retry(name, policy, node)`、
`add_node_with_timeout(name, policy, node)`、`set_cache(name, policy)` 与
`add_error_edge(from, handler)` 都返回构建器，因此一条链就能声明整套策略。之后 `CompiledGraph`
报告声明了什么：`retries()`、`timeout_of(node)`、`error_handler(node)`、`cache_policies()`、
`is_deferred(node)` 与 `node_metadata_for(node)`。

可编译示例集没有覆盖重试、超时或缓存，因此本页的 Rust 片段不展示它们；上面的签名就是全部接口，本页的
Python 片段是两种语言共同的行为参考。

## 常见陷阱

| 陷阱 | 后果 | 处理 |
|---|---|---|
| 给 Python 同步节点配超时 | `compile()` 阶段抛 `ValueError` | 改成异步节点，或使用 Rust 引擎 |
| 指望 `idle_timeout` 生效 | 阻塞式引擎只保存、不执行它 | 用 `run_timeout` |
| 重试策略没有判定条件 | `RuntimeError` 不会被重试 | 在 `retry_on` 里点名要重试的错误 |
| `max_attempts=1` | 只有一次尝试，没有重试 | 选择次数时把第一次执行算进去 |
| 处理节点又抛错 | 暴露的是处理节点的失败而不是原节点的 | 在处理节点里定下兜底值 |
| 给有副作用的节点加缓存 | 副作用只发生一次，输出被复用 | 只给纯节点加缓存 |
| 目标白名单漏掉真实目标 | 跳转在编译期校验失败 | 让白名单与它对应的边放在一起 |
| 在节点里读可变的全局变量 | 并行任务在它上面竞争 | 把值放进状态或 store |

## 下一步

- [可视化你的图](visualize.md) — 把图渲染成 Mermaid、PNG 或 DOT
- [概览](../persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](../persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
