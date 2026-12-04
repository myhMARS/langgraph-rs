# 最小状态图

<p class="subtitle">最小的完整图：START、一个节点、END。</p>

```python
import langgraph_rs as lg

graph = lg.StateGraph({"value": "last_value"})
graph.add_node("inc", lambda state: {"value": state["value"] + 1})
graph.add_edge(lg.START, "inc")
graph.add_edge("inc", lg.END)

print(graph.compile().invoke({"value": 0}))      # {'value': 1}
```

## 这张图

```mermaid
flowchart LR
    start(["START"]) --> inc["inc<br/>value + 1"]
    inc --> finish(["END"])
```

## 示例说明

- 一个通道（`value`）声明为 `last_value`：最新的写入获胜。
- 节点就是普通可调用对象 —— 没有装饰器，没有基类。
- `START` 与 `END` 是每张图都有的两个虚拟节点。

## 变体

把输入改成 `{"value": 10}`，结果就是 `{'value': 11}`。再加一个节点和一条指向 `END` 的边，就能看到两步
运行：每一步是一个 super-step，最后的打印是合并后的状态。

## 下一步

- [通道与 reducer](channels-and-reducers.md) — 写入如何合并：最新值、自定义 reducer、默认值
- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
