# Stores

<p class="subtitle">带命名空间与搜索的跨线程键值记忆。</p>

checkpointer 保存一个线程的状态；**store** 保存跨线程、跨运行的数据 —— 用户画像、缓存、学到的事实。
store 是按命名空间组织的键值文档，支持过滤、排序与 TTL，任何图都能在节点里读它。

store 的单位是一对值：命名空间元组加键。命名空间标识归属 —— `("users", "ada")`、`("docs", "42")` ——
键标识其下的文档，因此搜索能遍历整棵子树，不需要额外的索引。

## 命名空间是一棵树

命名空间是字符串元组；搜索遍历这棵树的一个前缀，所以值可以按用户、按文档，或按应用定义的任何维度分组。

<figure class="dg">
--8<-- "snippets/diagrams/store-tree.zh.svg"
<figcaption><strong>图 1。</strong>键挂在命名空间元组之下；前缀搜索返回整棵子树，<code>list_namespaces</code> 则枚举命名空间本身。</figcaption>
</figure>

图中两个命名空间各有两个键。`search(("users",))` 返回 `("users", "ada")` 及其它 `users` 命名空间下的
所有条目，`search(("users", "ada"))` 则收窄到一个。前缀逐段匹配，因此 `("users",)` 不会命中
`("users_archive",)`。

## 写入与读取

`put` 写入文档，`get` 以 `Item` 读回，`delete` 删除。键不存在时返回 `None`，而不是抛错。

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "ada"), "preferences", {"language": "en", "tone": "brief"})

item = store.get(("users", "ada"), "preferences")
print(item.key, item.value)            # preferences {'language': 'en', 'tone': 'brief'}
print(item.namespace)                  # ('users', 'ada')
print(item.score)                      # None —— 没有查询索引

store.delete(("users", "ada"), "preferences")
print(store.get(("users", "ada"), "preferences"))   # None
```

`Item` 带 `namespace`、`key`、`value`、`created_at`、`updated_at` 与 `score`。两个时间戳都由后端在每次写入时
打上，因此描述的是存储中的这一行，而不是最初的插入；Python API 返回带时区的 datetime，Rust 的 `StoreItem`
带毫秒时间戳。

同一个键写两次会替换值。store 没有局部更新：值是一整份 JSON 文档，改动时需要读出来、修改再写回。

## 搜索与枚举

`search` 先按前缀过滤，再应用可选的 filter、limit 与 offset。`list_namespaces` 回答另一个问题：某个前缀
下存在哪些命名空间。

```python
import langgraph_rs as lg

store = lg.InMemoryStore()
store.put(("users", "ada"), "name", {"first": "Ada"})
store.put(("users", "grace"), "name", {"first": "Grace"})
store.put(("users", "ada"), "role", {"title": "engineer"})
store.put(("docs", "42"), "summary", {"text": "a summary"})

print(sorted(item.key for item in store.search(("users",))))       # ['name', 'name', 'role']
print([item.namespace for item in store.search(("users", "ada"))])
# [('users', 'ada'), ('users', 'ada')]

print([item.value for item in store.search(("users", "ada"), filter={"title": "engineer"})])
# [{'title': 'engineer'}]

print([tuple(ns) for ns in store.list_namespaces(prefix=("users",))])
# [('users', 'ada'), ('users', 'grace')]

print([item.key for item in store.search(("users",), limit=1, offset=1)])   # ['role']
```

filter 是字段等值匹配，作用于值的顶层键。Rust 的 `SearchOptions` 还支持比较运算符 —— `$eq`、`$ne`、
`$gt`、`$gte`、`$lt`、`$lte` —— 其它运算符会返回 `Unsupported operator: {op}`。

`list_namespaces` 接受 `prefix`、`suffix` 与 `max_depth`，界面正需要它在不知道 id 的情况下枚举用户。
结果是排好序的，因此分页稳定。

## 向量搜索

配了索引的 store 按相似度排序，而不是按插入顺序返回。索引需要 embedder、维度数，以及要嵌入的字段名。

<figure class="dg">
--8<-- "snippets/diagrams/store-vector.zh.svg"
<figcaption><strong>图 2。</strong>写入时嵌入被索引的字段；查询用同样方式嵌入，命中按分数排序返回。</figcaption>
</figure>

```python
import langgraph_rs as lg

class TinyEmbedder:
    """两个维度：文本长度与一个常量。"""

    def embed_documents(self, texts):
        return [[float(len(text)), 1.0] for text in texts]

    def embed_query(self, text):
        return [float(len(text)), 1.0]

store = lg.InMemoryStore(index={"dims": 2, "embed": TinyEmbedder(), "fields": ["text"]})
store.put(("docs",), "d1", {"text": "a"})
store.put(("docs",), "d2", {"text": "bbbb"})

for hit in store.search(("docs",), query="abc"):
    print(hit.key, round(hit.score, 3))     # d2 0.997，然后是 d1 0.894
```

!!! note "内置的 embedder 只有 Python 那一套"
    `PyEmbedder` 由 `python` feature 提供。纯 Rust 程序要自己实现 `Embedder` trait ——
    `embed_documents(Vec<String>)` 与 `embed_query(&str)` —— 再交给 `IndexConfig`，因为 crate 不带原生
    的嵌入模型。

没有索引时，`query` 会被接受并忽略：所有条目返回的 `score` 都是 `None`。这让调用在"索引可选"时也能跑，
但它不是排序结果。

被索引的字段需要显式列出，只有这些字段会被嵌入。修改了被索引字段的文档必须重新写入，向量才会跟上新文本。

## 在节点里使用 store

store 通过 runtime 对象进入节点，不涉及任何全局状态。节点声明第二个参数，从 `runtime.store` 读取。

```python
import langgraph_rs as lg

def remember(state, runtime):
    runtime.store.put(("users",), state["user"], {"name": state["user"]})
    item = runtime.store.get(("users",), state["user"])
    return {"name": item.value["name"]}

graph = lg.StateGraph({"user": "last_value", "name": "last_value"})
graph.add_node("remember", remember)
graph.add_edge(lg.START, "remember")
graph.add_edge("remember", lg.END)

app = graph.compile(store=lg.InMemoryStore())
print(app.invoke({"user": "ada", "name": None}))    # {'user': 'ada', 'name': 'ada'}
```

不在节点参数里的辅助函数可以调用 `langgraph_rs.config.get_store()`。运行期间它返回指向同一个 store 的
桥接对象；运行之外它抛出 `RuntimeError: Called get_config outside of a runnable context`，与 LangGraph
一致。

store 可以在三处挂载：`compile(store=…)` 作为图的默认值，Rust 侧 `RunConfig::with_store` 针对单次运行，
`StateGraph::with_store` 针对构建器。运行级的 store 优先于编译时的默认值。

## 选择后端

| 后端 | 存储位置 | Feature | 什么时候选 |
|---|---|---|---|
| `InMemoryStore` | 进程内存 | 无 | 测试、notebook、进程内缓存 |
| `SqliteStore` | 单个文件 | `sqlite` | 单机、重启后保留、不想跑服务 |
| `RedisStore` | Redis 键 | `redis` | 多进程共享一个快速 store |
| `PostgresStore` | 单张表 | `postgres` | 多进程共享且希望能用 SQL 查看 |

每个方法都有以 `a` 为前缀的孪生版本（`aput`、`aget`、`asearch`、`adelete`、`alist_namespaces`、
`abatch`）供异步节点使用；同步方法也能在异步节点里调用，代价是阻塞工作线程。

```python
import asyncio
import langgraph_rs as lg

async def main():
    store = lg.InMemoryStore()
    await store.aput(("a",), "k", {"v": 1})
    item = await store.aget(("a",), "k")
    hits = await store.asearch(("a",))
    await store.adelete(("a",), "k")
    return item.value, [hit.key for hit in hits], store.get(("a",), "k")

print(asyncio.run(main()))       # ({'v': 1}, ['k'], None)
```

## Rust 侧

`InMemoryStore`、`SqliteStore`、`RedisStore` 与 `PostgresStore` 实现 `BaseStore` 端口，节点拿到
`Arc<dyn BaseStore>`，用命名空间切片调用同样的四个方法。

```rust
// 摘自 examples/store/native_demo.rs
use langgraph_rs::{BaseStore, InMemoryStore};
use serde_json::{Value, json};

fn namespace(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

let store = InMemoryStore::new();
let users_1 = namespace(&["users", "1"]);
store
    .put(&users_1, "name", json!({"first": "Ada", "last": "Lovelace"}))
    .expect("put");
let read = store.get(&users_1, "name").expect("get");
let users = store.search(&namespace(&["users"]), None, None).expect("search");
```

最简单形态的 `search` 接收 `(namespace_prefix, query: Option<&str>, limit: Option<usize>)`；
`search_with` 接收完整的 `SearchOptions`（filter、limit、offset），`list_namespaces` 接收
`NamespaceOptions`。它们都返回 `StoreItem`，`item.is_expired()` 说明 TTL 是否已到。`put_with_ttl` 的默认
实现忽略 TTL，因此不支持过期的后端会接受调用，但不作任何承诺。

## 常见陷阱

| 现象 | 原因 | 处理 |
|---|---|---|
| 已知前缀搜不到内容 | 命名空间是元组，不是点号字符串 | 传 `("users", "ada")`，而不是 `"users.ada"` |
| 写入之后 `get` 返回 `None` | 键或某个命名空间段不一致 | 用写入时的同一元组读回 |
| 文档是旧内容 | `put` 之后又原地修改了值 | 把整份文档重新写入 |
| `score` 是 `None` | 没有配置索引 | 建 store 时传 `index=…` |
| TTL 抛 `NotImplementedError` | `InMemoryStore` 不支持逐条 TTL | 换支持 TTL 的后端，或传 `ttl=None` |
| 节点里拿不到 store | 编译时没写 `compile(store=…)` | 在图编译处配置 store |
| 运行之外 `get_store()` 抛错 | 该辅助函数只在节点内存在 | 把 store 作为参数传给调用方 |

## 下一步

- [记忆](../memory.md) — 线程内的短期记忆 vs store 的长期记忆
- [时间旅行](../time-travel.md) — 查看线程历史、从检查点重放，或分叉
- [流式输出](../streaming.md) — 流式输出状态更新、自定义事件、模型 token 与工具调用
