# 中断

<p class="subtitle">在节点内部暂停、查看状态、带着答案继续。</p>

`interrupt()` 让运行暂停，并把一个值交给调用方。恢复时传回的值会成为 `interrupt()` 的返回值；节点随后
**从头**再跑一遍，此时答案已经可用。人工审批、继续前先编辑、运行中途填表，用的都是同一套机制。

中断不像失败那样把图炸开。它是一次被调度的暂停：引擎记录待执行任务、写下检查点、结束本次调用。线程仍然
活着，之后的调用继续它。Python API 在返回的状态里报告这次暂停；Rust API 以 `Err(Error::Interrupt)`
报告，下文的 Rust 一节会读它。

## 暂停与恢复的往返

`interrupt()` 在节点内抛起；引擎写下检查点、把载荷交回调用方，同一线程上的下一次调用带着答案重跑该节点。

<figure class="dg">
--8<-- "snippets/diagrams/interrupt-roundtrip.zh.svg"
<figcaption><strong>图 1。</strong>第一次调用停在 super-step 边界，留下暂停的检查点；恢复时重跑被中断的节点，并带着答案继续。</figcaption>
</figure>

上面一条道是一次调用：运行开始、某节点调用 `interrupt()`、引擎写下 `next` 仍指向该节点的检查点，调用方
收到载荷。下面一条道是同一线程上的下一次调用：节点重新执行，同一个调用返回答案而不是抛起，后续节点继续
执行。两条道之间没有任何东西在运行，因此暂停的检查点是唯一的桥梁。

## 单次中断

两个前提：图必须带 checkpointer 编译，每次运行都要有 `thread_id`，因为暂停的状态活在线程上。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "hitl"}}

print(app.invoke({"answer": None}, config))
# {'answer': None, '__interrupt__': [Interrupt(value='approve?', id='…', response_schema=None)]}

print(app.invoke(lg.Command(resume="yes"), config))   # {'answer': 'yes'}
```

在 Python 里，第一次调用的返回值是当时的状态，外加一个 `__interrupt__` 键承载载荷。这个键就是运行暂停的
唯一标志：节点抛起的异常不会逃到调用方。

没有 checkpointer 时暂停照样发生 —— 载荷以同样方式返回 —— 但没有可以继续的位置，所以恢复会失败：

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("go?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)

app = graph.compile()                                  # 不配 checkpointer
print(app.invoke({"answer": None}))                    # {'answer': None, '__interrupt__': [...]}

try:
    app.invoke(lg.Command(resume="yes"))
except RuntimeError as error:
    print(error)          # Cannot use Command(resume=...) without checkpointer
```

## 恢复对节点做了什么

答案不是从外部注入到调用点的；节点整体再执行一次，这一次 `interrupt()` 返回该值。因此调用之前的代码会跑
两遍。

```python
import langgraph_rs as lg

calls = []

def review(state):
    calls.append("ran")                 # 暂停之前的副作用
    answer = lg.interrupt("approve?")
    return {"answer": answer}

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("review", review)
graph.add_edge(lg.START, "review")
graph.add_edge("review", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "twice"}}

app.invoke({"answer": None}, config)               # 暂停
print(len(calls))                                  # 1
app.invoke(lg.Command(resume="yes"), config)       # 恢复
print(len(calls))                                  # 2 —— 节点又跑了一遍
```

由此得到规则：**中断之前的副作用必须幂等**，或者移动到在暂停之前就已提交的节点里。一个稍后会中断的节点里
发邮件、付款或写文件，每次恢复都会重来一次。

替代写法是两个节点。`prepare` 执行副作用并返回结果，该 super-step 提交这次写入；`review` 随后中断，因为它
只读取准备好的状态，重跑它的代价为零。

## 一个节点里多次中断

每次 `interrupt()` 暂停一次，恢复值按调用顺序消费。问两个问题的节点会恢复两次。

```python
import langgraph_rs as lg

def ask_twice(state):
    first = lg.interrupt("first?")
    second = lg.interrupt("second?")
    return {"log": [first, second]}

graph = lg.StateGraph({"log": "append"})
graph.add_node("n", ask_twice)
graph.add_edge(lg.START, "n")
graph.add_edge("n", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "two"}}

app.invoke({"log": []}, config)                    # 停在 "first?"
app.invoke(lg.Command(resume="A"), config)         # 停在 "second?"
print(app.invoke(lg.Command(resume="B"), config))  # {'log': ['A', 'B']}
```

中断 id 由节点、任务以及"这次调用是否已回答"推导而来，因此两个并行的 `Send` 任务各自中断时不会撞车，答案
会回到正确的任务上。

## 带更新地恢复

`Command` 同时携带两部分：状态补丁与恢复值。补丁在节点继续之前合并，这正是"审阅者改完稿子并一次性批准"的
写法。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value", "note": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "update"}}

app.invoke({"answer": None, "note": None}, config)          # 暂停
print(app.invoke(lg.Command(update={"note": "edited"}, resume="yes"), config))
# {'answer': 'yes', 'note': 'edited'}
```

更新走的是普通的状态合并，因此带 reducer 的通道按 reducer 处理。恢复值通过 `interrupt()` 的返回值抵达
节点，而不是通过状态。

## 静态断点

`compile(interrupt_before=[...])` 与 `interrupt_after=[...]` 无需调用 `interrupt()` 就能暂停。不产生载荷，
也不需要节点知道自己被断点包围。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"v": "last_value"})
graph.add_node("a", lambda state: {"v": 1})
graph.add_node("b", lambda state: {"v": state["v"] + 1})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), interrupt_before=["b"])
config = {"configurable": {"thread_id": "breakpoint"}}

print(app.invoke({"v": 0}, config))       # {'v': 1} —— "b" 没有执行
snapshot = app.get_state(config)
print(snapshot.next)                      # ('b',) —— 待执行的节点
print(snapshot.interrupts)                # () —— 静态暂停没有载荷
print(app.invoke(None, config))           # {'v': 2} —— 继续并完成
```

静态暂停与人工中断在快照上表现不同：静态暂停设置 `next`，`interrupts` 保持为空；`interrupt()` 会填充
`interrupts` 并把 `snapshot.interrupted` 置真。用 `None` 输入继续静态暂停；用 `Command(resume=…)` 回答
人工中断。

## 查看暂停的运行

`get_state` 报告下一步会跑什么、待处理的载荷是什么，以及暂停所在的 super-step 里有哪些任务。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"answer": "last_value"})
graph.add_node("ask", lambda state: {"answer": lg.interrupt("approve?")})
graph.add_edge(lg.START, "ask")
graph.add_edge("ask", lg.END)
app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "inspect"}}
app.invoke({"answer": None}, config)

snapshot = app.get_state(config)
print(snapshot.next)          # ('ask',) —— 恢复时会跑什么
print(snapshot.interrupted)   # True
print(snapshot.interrupts)    # (Interrupt(value='approve?', …),)
print(snapshot.values)        # {'answer': None} —— 暂停时的状态
print(snapshot.tasks)         # 暂停所在的任务，带自己的中断列表
```

`snapshot.tasks` 列出暂停所在 super-step 的任务，包括中断前已完成的兄弟节点，按声明顺序排列。被中断的任务
报告自己的中断，消费方据此在多个并行分支中找到那一个审批请求。

## 跨子图的中断

子图里抛出的中断会暂停父图：父图的 `next` 指向子图节点，父图上的 `Command(resume=…)` 会流入子图。

```python
import langgraph_rs as lg

inner = lg.StateGraph({"answer": "last_value"})
inner.add_node("ask", lambda state: {"answer": lg.interrupt("inner?")})
inner.add_edge(lg.START, "ask")
inner.add_edge("ask", lg.END)

outer = lg.StateGraph({"answer": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

app = outer.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "sub"}}
app.invoke({"answer": None}, config)                # 暂停
print(app.invoke(lg.Command(resume="ok"), config))  # {'answer': 'ok'}
```

父图需要 checkpointer；子图在编译时继承 saver。子图自己的检查点挂在某个命名空间下，恢复时才能重新找到暂停
的子任务。细节见[子图](subgraphs.md)。

## Rust 侧

Rust 的节点调用自由函数，并用 `?` 把 `Err` 向上传递；运行以 `Error::Interrupt` 报告暂停，`resume` 回答它。

```rust
// 摘自 examples/interrupt/native_demo.rs
.add_node("review", |state: &ReviewState| {
    // First run: unwinds with an interrupt. After `resume`, the same call returns
    // the JSON value supplied there.
    let answer = interrupt(json!({
        "question": format!("Approve `{}`?", state.draft),
        "options": ["approve", "reject"],
    }))?;
    let approved = answer
        .get("approved")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(NodeOutput::new().set("approved", approved))
})
```

调用方通过检查错误来识别暂停，而不是通过一个返回的键：

```rust
// 摘自 examples/interrupt/native_demo.rs
let paused = match graph.invoke(&ReviewState::default(), &config) {
    Err(error) if error.is_interrupt() => error.interrupt().expect("checked").clone(),
    Err(error) => panic!("unexpected error: {error}"),
    Ok(_state) => panic!("expected a pause"),
};
let paused_at = graph
    .get_state(thread)
    .expect("state reads")
    .expect("a paused thread has a checkpoint")
    .next;
let answer: Value = serde_json::from_str(ANSWER).expect("answer parses");
let final_state = graph.resume(thread, answer).expect("resume runs");
```

`paused` 是带载荷与节点名的 `Interrupt`，`paused_at` 是恢复时会执行的节点列表。`graph.get_state(thread)`
返回 `Option<StateSnapshot>`，其中 `next` 指向暂停的节点，与 Python 侧一致。
`resume_in(thread, namespace, value)` 直接恢复一个暂停的子图。

## 选择暂停方式

| 需求 | 机制 | 什么时候选 |
|---|---|---|
| 运行中途问人一个问题 | `interrupt(value)` | 暂停属于某个节点，并且要带载荷 |
| 在某个节点前后停下 | `interrupt_before` / `interrupt_after` | 断点是调试或查看的观察点 |
| 暂停、改状态、再继续 | `Command(update=…, resume=…)` | 审批同时需要一处修正 |
| 没有 checkpointer 也要暂停 | 不支持 | 配上 saver 并使用线程 |
| 彻底结束一次运行 | 协作式停止 | 工作是取消，而不是继续 |

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 恢复时抛 `RuntimeError` | 编译时没有 checkpointer | 配上 saver 并传线程 |
| 某个副作用执行了两次 | 节点从头重跑 | 移到更早的节点，或做成幂等 |
| 第二个问题被第一个答案回答 | 两次中断的恢复顺序错了 | 每次暂停恢复一次，按顺序进行 |
| 断点处 `snapshot.interrupts` 为空 | `interrupt_before` 产生的是静态暂停 | 改读 `snapshot.next` |
| 用 `None` 恢复没有反应 | 线程暂停在 `interrupt()` 上，而不是断点 | 发送 `Command(resume=…)` |
| 答案被忽略 | 恢复值进了状态，而不是进了中断 | 通过 `interrupt()` 返回它 |
| 子图的中断传不到调用方 | 父图编译时没有 checkpointer | 给父图配 saver |

## 下一步

- [子图](subgraphs.md) — 把编译好的图当作节点，拥有自己的命名空间
- [并行](parallelism.md) — superstep、扇出、汇合与 `Send`
- [容错](fault-tolerance.md) — 节点失败时的重试、超时与错误处理
