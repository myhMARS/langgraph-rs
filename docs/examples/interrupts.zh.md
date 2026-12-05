# 暂停等待人工输入

<p class="subtitle">暂停一次运行，再带着答案恢复。</p>

中断在节点执行途中挂起运行，并把一份载荷交给调用方。暂停是持久的：线程保留它的检查点，待执行的节点被
记录下来，恢复的进程不必是暂停的那个进程。恢复时节点从头重跑，这一次 `interrupt()` 返回答案而不再抛出。

## 问题

有一个审批步骤需要尚不存在的答案 —— 批准还是驳回草稿。程序先起草文档，在决策之前暂停，把问题交回调用
方，等答案到达之后收尾。

<figure class="dg">
--8<-- "snippets/diagrams/ex-interrupt-pause.zh.svg"
<figcaption><strong>图 1。</strong>第一次 <code>invoke</code> 跑完 <code>draft</code>，在
<code>review</code> 内部暂停并返回中断载荷；第二次带着答案重跑 <code>review</code>，让
<code>publish</code> 收尾。</figcaption>
</figure>

暂停既不是错误，也不是运行失败：已提交的写入保留，检查点写入磁盘，`snapshot.next` 指出本该运行的节点。
何时继续、带什么值继续，由调用方决定。

## 程序

```python
import langgraph_rs as lg


def review(state):
    answer = lg.interrupt({"question": f"Approve {state['draft']}?"})
    return {"approved": bool(answer["approved"])}


def publish(state):
    label = "published" if state["approved"] else "rejected"
    return {"draft": f"{state['draft']} [{label}]"}


graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
graph.add_node("draft", lambda state: {"draft": "Quarterly report v1"})
graph.add_node("review", review)
graph.add_node("publish", publish)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", "review")
graph.add_edge("review", "publish")
graph.add_edge("publish", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
config = {"configurable": {"thread_id": "review-1"}}

paused = app.invoke({"draft": "", "approved": False}, config)
print(paused["__interrupt__"][0].value)
print(app.get_state(config)["next"])

print(app.invoke(lg.Command(resume={"approved": True}), config))
```

```text
{'question': 'Approve Quarterly report v1?'}
('review',)
{'approved': True, 'draft': 'Quarterly report v1 [published]'}
```

暂停的结果里带着 `__interrupt__`，每个被暂停的任务对应一项；`.value` 就是调用 `interrupt()` 时传入
的载荷。快照的 `next` 是 `('review',)`，也就是将要重跑的节点。`Command(resume=…)` 提供第二次执行时
`interrupt()` 的返回值，于是 `review` 正常完成并写入 `approved`。

## 节点会跑两次

重放这一点会改变节点的写法。

<figure class="dg">
--8<-- "snippets/diagrams/ex-interrupt-replay.zh.svg"
<figcaption><strong>图 2。</strong>节点体在暂停前执行一次、恢复后再执行一次，所以
<code>interrupt()</code> 之前的任何动作 —— 一次写入、一次 HTTP 调用、一个计数器 —— 都会发生两次。</figcaption>
</figure>

```python
import langgraph_rs as lg

seen = []


def review(state):
    seen.append(state["draft"])
    answer = lg.interrupt({"question": "approve"})
    return {"approved": bool(answer.get("approved"))}


graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
graph.add_node("draft", lambda state: {"draft": "v1"})
graph.add_node("review", review)
graph.add_edge(lg.START, "draft")
graph.add_edge("draft", "review")
graph.add_edge("review", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver())
thread = "twice"
app.invoke({"draft": "", "approved": False}, thread_id=thread)
print("after pause:", len(seen))
app.invoke(lg.Command(resume={"approved": True}), thread_id=thread)
print("after resume:", len(seen))
```

```text
after pause: 1
after resume: 2
```

因此任何带副作用的动作都要放到答案到达之后，或者加上守卫，让第二遍成为空操作。

## 在编译期暂停

`interrupt_before` 与 `interrupt_after` 在固定位置暂停图，不需要改动任何节点。固定暂停不会出现在
`snapshot.interrupts` 里；它表现为 `next` 指向尚未运行的节点，并用 `continue_thread` 继续。

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("a", lambda state: {"value": 1})
graph.add_node("b", lambda state: {"value": 2})
graph.add_edge(lg.START, "a")
graph.add_edge("a", "b")
graph.add_edge("b", lg.END)

app = graph.compile(checkpointer=lg.InMemorySaver(), interrupt_before=["b"])
thread = "static"
print(app.invoke({"value": 0}, thread_id=thread))
snapshot = app.get_state(thread)
print(snapshot["next"], snapshot["interrupts"])
print(app.continue_thread(thread))
```

```text
{'value': 1}
('b',) ()
{'value': 2}
```

## 同一张图的 Rust 写法

原生 API 把暂停报告成 `Err(Error::Interrupt)`，而不是结果里的一个值，并用
`graph.resume(thread, value)` 恢复。

```rust
// examples/interrupt/native_demo.rs —— 同一个审批图在原生 API 上的写法。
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

```rust
// examples/interrupt/native_demo.rs —— 识别暂停并恢复线程。
let paused = match graph.invoke(&ReviewState::default(), &config) {
    Ok(state) => state,
    Err(error) if error.is_interrupt() => error.interrupt().expect("checked").clone(),
    Err(error) => panic!("unexpected error: {error}"),
};
let snapshot = graph
    .get_state(thread)
    .expect("state reads")
    .expect("a paused thread has a checkpoint");
let paused_at = snapshot.next.first().cloned().unwrap_or_default();
let final_state = graph.resume(thread, answer).expect("resume runs");
```

`error.interrupt()` 返回带节点名与载荷的 `Interrupt` 结构；`error.is_interrupt()` 用来把暂停和真正的
失败区分开。

## 为什么能工作

1. `review` 调用 `interrupt(payload)`，节点以 `Error::Interrupt` 展开，引擎写入记录载荷与待执行节点的
   检查点。
2. `invoke` 返回时 `__interrupt__` 已被填充，`get_state` 报告 `next = ('review',)`。
3. `Command(resume=answer)` 从该检查点重新启动线程；`review` 从第一行开始执行，这一次 `interrupt()`
   返回 `answer` 而不抛错。
4. 节点返回它的写入，`publish` 在下一个 super-step 运行，运行结束。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 在 `interrupt()` 之前做副作用 | 副作用执行两次：暂停前一次、恢复后一次 | 放到答案到达之后，或加守卫 |
| 在节点外调用 `interrupt()` | `RuntimeError: interrupt() can only be called from inside a running graph node` | 只在节点代码里调用 |
| 没有 checkpointer | 没有可暂停的线程，也就无法恢复 | 用 saver 编译 |
| 指望固定暂停出现在 `snapshot.interrupts` 里 | 固定暂停通过 `next` 报告，不在该列表里 | 读 `next`，用 `continue_thread` 继续 |
| 恢复值节点解析不了 | 检查点已写入，节点在第二遍失败 | 校验载荷，或让它保持普通对象 |

## 下一步

- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
- [异步节点](async-nodes.md) — await 节点与并发的 super-step
- [提前停止运行](cooperative-stop.md) — 在 super-step 边界停下，保留已完成的工作
