# 通道与 reducer

<p class="subtitle">写入如何合并：最新值、自定义 reducer、默认值。</p>

`"append"` 让每次写入追加到列表；也可以直接传 Python 函数作为 reducer。

```python
import operator
from typing import Annotated, TypedDict
import langgraph_rs as lg

graph = lg.StateGraph({"items": "append"})
graph.add_node("add", lambda state: {"items": ["b"]})
graph.add_edge(lg.START, "add")
graph.add_edge("add", lg.END)
print(graph.compile().invoke({"items": ["a"]}))  # {'items': ['a', 'b']}

# TypedDict + Annotated 的写法同样可用
class State(TypedDict, total=False):
    total: Annotated[int, operator.add]

g2 = lg.StateGraph(State)
g2.add_node("n", lambda state: {"total": 5})
g2.add_edge(lg.START, "n")
g2.add_edge("n", lg.END)
print(g2.compile().invoke({"total": 10}))        # {'total': 15}
```

## 这张图

```mermaid
flowchart LR
    start(["START"]) --> node["节点 n<br/>返回 total 5 与 items [x]"]
    node --> merge{"按通道分别合并"}
    merge -->|"total，operator.add"| sum["10 + 5 = 15"]
    merge -->|"items，append"| list["[已有项, x]"]
    sum --> finish(["END"])
    list --> finish
```

## 示例说明

- `append` 是内置 reducer：写入会扩展列表，而不是替换它。
- `TypedDict` + `Annotated[int, operator.add]` 是逐字段声明 reducer 的写法。
- reducer 接收已存的值与新的写入，返回合并后的值。

## 变体

把输入换成 `{"items": []}`，reducer 就没有可扩展的内容。把 `operator.add` 换成 `max` 一类的函数，就会保留
最大的写入而不是最后一个 —— 任何同签名的可调用对象都能当 reducer。

## 下一步

- [条件路由](conditional-routing.md) — 把运行送进循环的路由器
- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
