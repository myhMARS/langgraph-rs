# 子图

<p class="subtitle">把编译好的图当作节点，拥有自己的命名空间。</p>

编译后的图本身就可以当节点用，这就是组合方式：子图有自己的通道、检查点命名空间与中断，父图只看到边界
放行的那部分。

## 把编译好的图当节点

子图就是一个节点，只是它的函数体是另一张图。它运行在自己的命名空间里，因此检查点与流式块都能与父图区分开。

```mermaid
flowchart TB
    subgraph parent["父图"]
        start(["START"]) --> pre["准备"]
        pre --> sub["节点：research<br/>一张编译好的图"]
        sub --> post["汇总"]
        post --> finish(["END"])
    end
    subgraph inner["research 子图"]
        r1(["START"]) --> search["检索"]
        search --> rank["排序"]
        rank --> r2(["END"])
    end
    sub --> r1
    r2 --> post
```

来自子图的流式块会带命名空间 `research`，调用方据此区分父级与子级事件。

## 组合两张图

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

print(outer.compile().invoke({"x": 0}))          # {'x': 1}
```

子图与父图共享它声明过的通道名：它对 `x` 的写入由父图 `x` 的 reducer 合并。

## 命名空间

每次子图运行都有自己的检查点命名空间（`sub:<uuid>`）。父图下的历史与中断可以按命名空间下钻，恢复某个
子图不会动到兄弟分支。

## 中断会向上传播

子图里的 `interrupt()` 会暂停**父图**：父图的 `next` 指向子图节点，父图上的 `Command(resume=...)` 会
流入子图。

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
app.invoke({"answer": None}, config)              # 暂停
print(app.invoke(lg.Command(resume="ok"), config))   # {'answer': 'ok'}
```

## 跨边界流式输出

`subgraphs=True` 时内层的块带子图命名空间：

```python
import langgraph_rs as lg

inner = lg.StateGraph({"x": "last_value"})
inner.add_node("i", lambda state: {"x": 1})
inner.add_edge(lg.START, "i")
inner.add_edge("i", lg.END)

outer = lg.StateGraph({"x": "last_value"})
outer.add_node("sub", inner.compile())
outer.add_edge(lg.START, "sub")
outer.add_edge("sub", lg.END)

for namespace, payload in outer.compile().stream(
    {"x": 0}, stream_mode="updates", subgraphs=True
):
    print(namespace, payload)
# ('sub:0c0f9bf3-…',) {'i': {'x': 1}}
# ()                  {'sub': {'x': 1}}
```

## 跳回父图

子图里的节点可以返回 `Command(graph=PARENT)` 把控制权交给父图，用 `Command(goto=...)` 指定父图的下一站。

## 状态映射

Rust 构建器另有 `add_subgraph_mapped`，可以显式映射形状不同的父子状态。Python 侧的两张图共享通道名，
所以要么保持形状一致，要么在包装节点里做映射。

## Rust

```rust
// 节选：可运行的完整版本见 examples/subgraph/native_demo.rs
let inner = /* 已编译的图 */;
let outer = StateGraph::<State>::new().add_subgraph("sub", inner);
```

## 下一步

- [工作流与智能体](workflows-and-agents.md) — 六种编排形状，每种都是一个完整程序
- [状态与记忆](persistence/index.md) — 线程用 checkpoint，跨线程数据用 store
- [Checkpointers](persistence/checkpointers.md) — 保存、查看并恢复一个线程的状态
