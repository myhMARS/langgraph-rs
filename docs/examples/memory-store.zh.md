# 记忆与 store

<p class="subtitle">活得比线程更久的事实。</p>

store 是挂在「编译好的图」上、而不是挂在线程上的命名空间键值空间。检查点记住的是一次运行；store 记住的
是多次运行、多个线程或多个图必须共享的事实 —— 用户档案、文档缓存、一次昂贵查询的结果。两者并存：一张图
可以同时带 checkpointer 与 store。

## 问题

两次运行、两个线程、一个事实。第一次运行在某个命名空间下写入一份档案，第二次运行在另一个线程上把它读
回来 —— 而那个线程本来是从空白开始的。如果这个值属于检查点状态，第二个线程就看不到它。

<figure class="dg">
--8<-- "snippets/diagrams/ex-store-namespaces.zh.svg"
<figcaption><strong>图 1。</strong>一个节点通过 <code>runtime.store</code> 写入键，另一个节点把它
读回；store 属于编译好的图，因此运行该图的任何线程都看到同一批条目。</figcaption>
</figure>

节点通过收到的 runtime 参数访问 store：`runtime.store` 就是编译这张图时传入的对象，未配置 store 时为
`None`。在节点内也可以用 `langgraph_rs.config.get_store()` 拿到同一个对象，这是 LangGraph 代码惯用的
入口。

## 程序

```python
import langgraph_rs as lg

store = lg.InMemoryStore()


def remember(state, runtime):
    runtime.store.put(("profile",), "name", {"value": state["name"]})
    return {}


def recall(state, runtime):
    found = runtime.store.get(("profile",), "name")
    return {"seen": found.value["value"] if found else "missing"}


writer_graph = lg.StateGraph({"name": "last_value"})
writer_graph.add_node("remember", remember)
writer_graph.add_edge(lg.START, "remember")
writer_graph.add_edge("remember", lg.END)

reader_graph = lg.StateGraph({"seen": "last_value"})
reader_graph.add_node("recall", recall)
reader_graph.add_edge(lg.START, "recall")
reader_graph.add_edge("recall", lg.END)

writer = writer_graph.compile(store=store)
reader = reader_graph.compile(store=store)

print(writer.invoke({"name": "ada"}, thread_id="a"))
print(reader.invoke({"seen": ""}, thread_id="b"))
print(reader.invoke({"seen": ""}, thread_id="c"))
```

```text
{'name': 'ada'}
{'seen': 'ada'}
{'seen': 'ada'}
```

写入节点不返回任何写入，所以结果是它收到的状态。两次读取用不同的线程，仍然都拿到 `ada`，因为值不在
线程里，而在 store 里。把两张单独的图用同一个 `store` 对象编译，正是它们共享数据的原因。

## store 的接口

五个操作覆盖整套接口：`put`、`get`、`delete`、`search`，以及命名空间列表。

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "1"), "name", {"first": "Ada"})
store.put(("users", "2"), "name", {"first": "Grace"})

print(store.get(("users", "1"), "name").value)
print(sorted(f"{'/'.join(item.namespace)}:{item.key}" for item in store.search(("users",))))
print(sorted("/".join(namespace) for namespace in store.list_namespaces()))
```

```text
{'first': 'Ada'}
['users/1:name', 'users/2:name']
['users/1', 'users/2']
```

`get` 返回带 `namespace`、`key`、`value` 与时间戳的条目，键不存在时返回 `None`。`search` 接收命名
空间前缀，所以 `("users",)` 列出两个用户，而 `("users", "1")` 只列出一个。命名空间是字符串元组；
直接传字符串也可以，会按单段命名空间处理。

## 同一张图的 Rust 写法

原生侧使用 `BaseStore` trait，它的方法接收命名空间切片与键。

```rust
// examples/store/native_demo.rs —— 同样的操作通过 BaseStore trait 完成。
// `namespace(&["users", "1"])` 是同一文件里构造 Vec<String> 的辅助函数。
use langgraph_rs::{BaseStore, InMemoryStore};
use serde_json::{Value, json};

let users_1 = namespace(&["users", "1"]);

store
    .put(&users_1, "name", json!({"first": "Ada", "last": "Lovelace"}))
    .expect("put");

let read = store.get(&users_1, "name").expect("get");
let users = store
    .search(&namespace(&["users"]), None, None)
    .expect("search");
```

`search` 的最后两个参数是查询与条数上限，这正是原生 API 与 Python 绑定不同之处 —— 后者为它们提供了
默认值。在节点内，`langgraph_rs::get_store()` 返回编译图时传入的同一个 `Arc<dyn BaseStore>`。

## 为什么能工作

| 操作 | 签名（Python） | 说明 |
|---|---|---|
| `put` | `put(namespace, key, value)` | 同命名空间同名键会被覆盖 |
| `get` | `get(namespace, key)` | 返回条目或 `None` |
| `delete` | `delete(namespace, key)` | 删除一个条目 |
| `search` | `search(namespace_prefix, query=None, limit=None)` | 按前缀列出条目 |
| `list_namespaces` | `list_namespaces()` | 列出至少有一条记录的命名空间 |

1. `compile(store=store)` 把 store 交给编译好的图，而不是交给某个线程。
2. 写入节点调用 `runtime.store.put`，在 `("profile",)` 下写一条记录。
3. 读取图用同一个对象编译，所以 `get` 在第一个读取线程和第二个读取线程上都能找到它。
4. 因为 store 按图持久化而不是按线程持久化，整个过程都不需要 checkpointer，值也能跨两次读取存活。

## 常见陷阱

| 错误 | 会发生什么 | 处理 |
|---|---|---|
| 没挂 store 就访问 `runtime.store` | 它是 `None`，属性访问失败 | 用 `store=…` 编译，或在原生侧用 `CompileOptions` / `RunConfig` |
| 以为下个线程的状态里会有 store 条目 | 除非节点把它写成写入，否则读取不会并入状态 | 像 `recall` 那样把值作为写入返回 |
| 用完整命名空间去搜子树 | `search(("users", "1"))` 只列出该用户 | 用覆盖子树的那个前缀搜索 |
| 以为 store 是每次运行独立的 | store 挂在编译好的图上 | 需要一致的图共享同一个 store 对象 |
| 把运行期数据放进 store | 条目会活过这次运行与这个线程 | 状态放通道，事实放 store |

## 下一步

- [暂停等待人工输入](interrupts.md) — 暂停一次运行，再带着答案恢复
- [流式观察一次运行](streaming.md) — 同一次运行，用 values、updates、custom 数据块观察
- [异步节点](async-nodes.md) — await 节点与并发的 super-step
