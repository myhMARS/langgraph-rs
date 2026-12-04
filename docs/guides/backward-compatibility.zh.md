# 向前兼容

<p class="subtitle">在不打断暂停线程的前提下上线新的图版本。</p>

检查点比写它的代码活得久。在有线程暂停或跑到一半时上线新版本代码是常态，所以值得弄清楚：一次改动对在飞的
运行到底做了什么。

## 新代码遇到暂停中的线程

新代码会加载存放的值、执行存放的任务。只有两者都仍然合理，这次改动才是安全的。

```mermaid
flowchart TB
    deploy["部署新的图版本"] --> load["加载检查点"]
    load --> values{"值仍符合<br/>schema 吗"}
    values -- 否 --> migrate["迁移已存的值"]
    values -- 是 --> tasks{"待执行的节点名<br/>仍然注册吗"}
    tasks -- 否 --> error["恢复失败：<br/>节点未注册"]
    tasks -- 是 --> resume["恢复并继续"]
    migrate --> resume
```

值是数据，节点名是契约。

## 检查点里有什么

检查点存三样东西：**通道值**（图状态）、**待执行任务**（下一个 super-step 调度的节点）与**元数据**
（step、source、parents）。恢复运行就是加载值、执行待执行任务 —— 所以一次改动安全与否，取决于这两者是否
仍然讲得通。

## 每种改动的效果

实测方法：让线程停在某个节点上，换一份图，再恢复：

| 线程暂停时的改动 | 结果 | 该怎么做 |
|---|---|---|
| 重命名**待执行**的节点 | `RuntimeError: node 'step' is not registered in this graph` | 保持节点名稳定，或先迁移线程 |
| 重命名已经跑过的节点 | 正常恢复 —— 旧名字只留在历史里 | 无需处理 |
| 给状态 schema 加一个通道 | 正常恢复；新通道拿到默认值 | 无需处理 |
| 删除一个通道 | 正常恢复；存下来的键不再被读取 | 无需处理 |
| 在下游加一个节点 | 正常恢复并继续进入新节点 | 无需处理 |
| 改变通道的 reducer | 能恢复，但 reducer 会看到旧值 —— 类型不匹配时在**你的** reducer 里失败 | 先迁移已存的值 |
| 改变中断的 `response_schema` | 不再通过校验的恢复payload会被拒绝，运行保持暂停 | 先迁移，或用匹配的payload恢复 |

表背后的规则：**值是数据，节点名是契约**。只碰到状态形状的改动都是增量、安全的；改变待执行任务身份的改动
不是。

## 迁移一个暂停中的线程

当改动本身不安全时，在恢复前重写状态。`update_state` 走与节点相同的通道，所以检查点最终与新代码一致。

```python
import langgraph_rs as lg

def build_old():
    graph = lg.StateGraph({"draft": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?")})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph

def build_new():
    graph = lg.StateGraph({"draft": "last_value", "approved": "last_value"})
    graph.add_node("review", lambda state: {"draft": lg.interrupt("ok?"), "approved": True})
    graph.add_edge(lg.START, "review")
    graph.add_edge("review", lg.END)
    return graph

saver = lg.InMemorySaver()
config = {"configurable": {"thread_id": "migrate"}}

paused = build_old().compile(checkpointer=saver)
paused.invoke({"draft": "v1"}, config)
print(paused.get_state(config).values)          # {'draft': 'v1'}

upgraded = build_new().compile(checkpointer=saver)
upgraded.update_state(config, {"approved": False})   # 补上新代码期待的字段
print(upgraded.get_state(config).values)             # {'draft': 'v1', 'approved': False}

print(upgraded.invoke(lg.Command(resume="yes"), config))   # {'draft': 'yes', 'approved': True}
```

`update_state` 还能移动指针（`as_node=`），这正是"下一个节点已经不存在"时重新路由线程的办法。

## 升级准则

1. **把节点名当公开接口。** 重命名一个节点，对任何停在它上面的线程都是破坏性变更。
2. **重命名前先排空。** 部署前让暂停的线程跑完（或先迁移）。
3. **优先做增量的 schema 改动。** 加一个带默认值的通道是免费的；改通道的类型或 reducer 不是。
4. **给线程做版本，而不是给图做版本。** 改动无法调和时，用新的 `thread_id` 从干净状态开始。
5. **保持 checkpointer 格式稳定。** 线程中途换后端需要导出再导入；payload 是 JSON，任何 saver 都能往返。

## 下一步

- [示例](../examples/index.md) — 十二个可直接运行的示例，覆盖文档所述的功能面
- [最小状态图](../examples/minimal-state-graph.md) — 最小的完整图：START、一个节点、END
- [通道与 reducer](../examples/channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
