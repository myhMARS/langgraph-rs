"""Store (`BaseStore` / `InMemoryStore`) parity cases."""
from __future__ import annotations

import asyncio
import datetime
import time

from typing import TypedDict

from audit import observe
from audit.harness import case


class StoreState(TypedDict, total=False):
    value: str


def _ts(value):
    if isinstance(value, datetime.datetime):
        return "datetime"
    return observe.value(value)


def _item(item):
    return {
        "namespace": list(item.namespace),
        "key": item.key,
        "value": observe.value(item.value),
        "created_at": _ts(item.created_at),
        "updated_at": _ts(item.updated_at),
    }


def _items(result):
    return [_item(item) for item in result]


def _namespaces(rows):
    return sorted([list(namespace) for namespace in rows])


@case("store: put and get an item", "store")
def put_get(engine):
    store = engine.InMemoryStore()
    store.put(("users", "1"), "profile", {"name": "Ada", "age": 36})
    return _item(store.get(("users", "1"), "profile"))


@case("store: get of a missing item", "store")
def get_missing(engine):
    store = engine.InMemoryStore()
    return {
        "item": observe.value(store.get(("users", "1"), "missing")),
        "namespace": store.get(("nope",), "missing"),
    }


@case("store: put overwrites and keeps created_at", "store")
def put_overwrite(engine):
    store = engine.InMemoryStore()
    store.put(("n",), "k", {"v": 1})
    first = store.get(("n",), "k")
    store.put(("n",), "k", {"v": 2})
    second = store.get(("n",), "k")
    return {
        "first": _item(first),
        "second": _item(second),
        "created_same": first.created_at == second.created_at,
        "value": second.value,
    }


@case("store: search by namespace prefix", "store")
def search_prefix(engine):
    store = engine.InMemoryStore()
    store.put(("users", "1"), "a", {"v": 1})
    store.put(("users", "2"), "b", {"v": 2})
    store.put(("teams", "1"), "c", {"v": 3})
    return {
        "all": _items(store.search(("users",))),
        "deep": _items(store.search(("users", "1"))),
        "root": _items(store.search(())),
    }


@case("store: search with a query and paging", "store")
def search_query(engine):
    store = engine.InMemoryStore()
    for index in range(4):
        store.put(("items",), f"k{index}", {"text": f"note {index}"})
    return {
        "query": _items(store.search(("items",), query="note 2")),
        "limit": _items(store.search(("items",), limit=2)),
        "offset": _items(store.search(("items",), offset=2)),
        "query_miss": _items(store.search(("items",), query="nothing")),
    }


@case("store: list_namespaces", "store")
def list_namespaces(engine):
    store = engine.InMemoryStore()
    store.put(("a",), "1", {"v": 1})
    store.put(("a", "b"), "2", {"v": 2})
    store.put(("a", "b", "c"), "3", {"v": 3})
    store.put(("x",), "4", {"v": 4})
    return {
        "all": _namespaces(store.list_namespaces()),
        "prefix": _namespaces(store.list_namespaces(prefix=("a",))),
        "suffix": _namespaces(store.list_namespaces(suffix=("b",))),
        "depth": _namespaces(store.list_namespaces(max_depth=1)),
    }


@case("store: delete an item", "store")
def delete_item(engine):
    store = engine.InMemoryStore()
    store.put(("n",), "k", {"v": 1})
    store.delete(("n",), "k")
    return {
        "item": observe.value(store.get(("n",), "k")),
        "search": _items(store.search(("n",))),
    }


@case("store: batch put, get and delete", "store")
def batch_ops(engine):
    store = engine.InMemoryStore()
    results = store.batch(
        [
            ("put", ("n",), "a", {"v": 1}),
            ("put", ("n",), "b", {"v": 2}),
            ("get", ("n",), "a"),
            ("delete", ("n",), "b"),
        ]
    )
    return {
        "results": [_item(item) if hasattr(item, "namespace") else observe.value(item) for item in results],
        "after": _items(store.search(("n",))),
    }


def _scored(items):
    return [
        {
            "key": item.key,
            "value": observe.value(item.value),
            "score": None if item.score is None else round(item.score, 6),
        }
        for item in items
    ]


def _embed(texts):
    return [[float(len(text)), float(text.count("a")), 1.0] for text in texts]


@case("store: vector search scores the whole value JSON", "store")
def vector_whole_value(engine):
    store = engine.InMemoryStore(index={"embed": _embed, "dims": 3})
    store.put(("docs",), "a", {"text": "apple"})
    store.put(("docs",), "b", {"text": "banana"})
    return _scored(store.search(("docs",), query="apple"))


@case("store: vector search indexes a named field", "store")
def vector_named_field(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["text"]}
    )
    store.put(("docs",), "a", {"text": "apple", "note": "x"})
    store.put(("docs",), "b", {"text": "banana", "note": "y"})
    return _scored(store.search(("docs",), query="apple"))


@case("store: vector search embeds a list field as one text", "store")
def vector_list_field(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["tags"]}
    )
    store.put(("docs",), "a", {"tags": ["apple", "red"]})
    store.put(("docs",), "b", {"tags": ["banana", "yellow"]})
    return _scored(store.search(("docs",), query="apple"))


@case("store: vector search honours filter and offset", "store")
def vector_filter_offset(engine):
    store = engine.InMemoryStore(index={"embed": _embed, "dims": 3})
    for index, text in enumerate(["apple", "apricot", "banana"]):
        store.put(("docs",), str(index), {"text": text, "kind": "fruit"})
    filtered = store.search(("docs",), query="apple", filter={"kind": "fruit"}, limit=2)
    paged = store.search(("docs",), query="apple", limit=1, offset=1)
    return {
        "filtered": _scored(filtered),
        "paged": _scored(paged),
    }


@case("store: vector search reads wildcard paths", "store")
def vector_wildcard_path(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["items[*].text"]}
    )
    store.put(
        ("docs",),
        "a",
        {"items": [{"text": "apple"}, {"text": "banana"}]},
    )
    return _scored(store.search(("docs",), query="apple"))


@case("store: vector search reads indexed positions", "store")
def vector_index_path(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["items[-1].text"]}
    )
    store.put(
        ("docs",),
        "a",
        {"items": [{"text": "apple"}, {"text": "banana"}]},
    )
    return _scored(store.search(("docs",), query="banana"))


@case("store: vector search reads multi-field paths", "store")
def vector_multi_field_path(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["{title,body}"]}
    )
    store.put(("docs",), "a", {"title": "apple", "body": "green fruit"})
    return _scored(store.search(("docs",), query="apple"))


@case("store: comparison filters and unsupported operators", "store")
def filter_operators(engine):
    store = engine.InMemoryStore()
    store.put(("u",), "a", {"age": 5, "tag": "y"})
    store.put(("u",), "b", {"age": 15, "tag": "x"})
    results = {
        "gt": [item.key for item in store.search(("u",), filter={"age": {"$gt": 10}})],
        "lte": [item.key for item in store.search(("u",), filter={"age": {"$lte": 10}})],
        "ne": [item.key for item in store.search(("u",), filter={"age": {"$ne": 5}})],
        "eq": [item.key for item in store.search(("u",), filter={"age": 15})],
    }
    try:
        store.search(("u",), filter={"tag": {"$in": ["x"]}})
        errors = None
    except Exception as exc:  # noqa: BLE001 - compared by shape
        errors = {"type": type(exc).__name__, "message": str(exc)}
    return {"results": results, "errors": errors}


@case("store: batch runs search and namespace ops", "store")
def batch_search_and_namespaces(engine):
    store = engine.InMemoryStore()
    results = store.batch(
        [
            engine.PutOp(("u", "1"), "a", {"x": 1}),
            engine.GetOp(("u", "1"), "a"),
            engine.SearchOp(("u",), limit=5),
            engine.ListNamespacesOp(),
        ]
    )
    return {
        "get": _item(results[1]),
        "search": _items(results[2]),
        "namespaces": _namespaces(results[3]),
    }


@case("store: namespace match conditions and pending writes", "store")
def namespace_match_conditions(engine):
    store = engine.InMemoryStore()
    for namespace in (("a", "x"), ("a", "y"), ("b", "z")):
        store.put(namespace, "k", {"v": 1})
    prefix = store.batch(
        [engine.ListNamespacesOp(match_conditions=(engine.MatchCondition("prefix", ("a",)),))]
    )[0]
    suffix = store.batch(
        [engine.ListNamespacesOp(match_conditions=(engine.MatchCondition("suffix", ("x",)),))]
    )[0]
    pending = store.batch(
        [
            engine.PutOp(("new", "ns"), "k", {"v": 2}),
            engine.ListNamespacesOp(
                match_conditions=(engine.MatchCondition("prefix", ("new",)),)
            ),
        ]
    )[1]
    get_created = store.batch(
        [
            engine.GetOp(("ghost",), "missing"),
            engine.ListNamespacesOp(
                match_conditions=(engine.MatchCondition("prefix", ("ghost",)),)
            ),
        ]
    )[1]
    return {
        "prefix": _namespaces(prefix),
        "suffix": _namespaces(suffix),
        "pending": _namespaces(pending),
        "get_created": _namespaces(get_created),
    }


@case("store: batch ignores a per-op TTL", "store")
def batch_put_ttl(engine):
    store = engine.InMemoryStore()
    store.batch([engine.PutOp(("u",), "a", {"x": 1}, ttl=1.0)])
    return _item(store.get(("u",), "a"))


@case("store: batch search sees only pre-existing items", "store")
def batch_search_indexed(engine):
    store = engine.InMemoryStore(index={"embed": _embed, "dims": 3})
    store.put(("docs",), "a", {"text": "apple"})
    results = store.batch(
        [
            engine.PutOp(("docs",), "b", {"text": "banana"}),
            engine.SearchOp(("docs",), query="banana"),
        ]
    )
    return {
        "search": _scored(results[1]),
        "keys": sorted(item.key for item in store.search(("docs",))),
    }


@case("store: batch PutOp with None deletes", "store")
def batch_delete(engine):
    store = engine.InMemoryStore()
    store.put(("u",), "a", {"x": 1})
    store.put(("u",), "b", {"x": 2})
    results = store.batch(
        [
            engine.PutOp(("u",), "a", None),
            engine.GetOp(("u",), "a"),
        ]
    )
    return {
        "get_before_delete": _item(results[1]),
        "after": sorted(item.key for item in store.search(("u",))),
    }


@case("store: batch honours PutOp index settings", "store")
def batch_index_setting(engine):
    store = engine.InMemoryStore(
        index={"embed": _embed, "dims": 3, "fields": ["text"]}
    )
    store.batch(
        [
            engine.PutOp(("docs",), "a", {"text": "apple"}, index=False),
            engine.PutOp(
                ("docs",),
                "b",
                {"text": "apple", "note": "banana"},
                index=["note"],
            ),
        ]
    )
    return {
        "unindexed": _scored(store.search(("docs",), query="apple")),
        "note": _scored(store.search(("docs",), query="banana")),
    }


@case("store: abatch matches batch results", "store")
def abatch_matches_batch(engine):
    def build():
        store = engine.InMemoryStore(index={"embed": _embed, "dims": 3})
        store.put(("docs",), "a", {"text": "apple"})
        return store

    ops = lambda: [
        engine.PutOp(("docs",), "b", {"text": "banana"}),
        engine.SearchOp(("docs",), query="banana"),
        engine.GetOp(("docs",), "b"),
        engine.ListNamespacesOp(),
    ]

    sync_store = build()
    sync = sync_store.batch(ops())

    async_store = build()
    async_results = asyncio.run(async_store.abatch(ops()))

    def shape(results, store):
        return {
            "search": _scored(results[1]),
            "get": _item(results[2]) if results[2] is not None else None,
            "namespaces": _namespaces(results[3]),
            "keys": sorted(item.key for item in store.search(("docs",))),
        }

    return {"sync": shape(sync, sync_store), "async": shape(async_results, async_store)}


@case("store: async vector search honours filter and paging", "store")
def async_vector_search(engine):
    async def scenario():
        store = engine.InMemoryStore(index={"embed": _embed, "dims": 3})
        for key, text, kind in (
            ("a", "apple", "fruit"),
            ("b", "apricot", "fruit"),
            ("c", "banana", "fruit"),
            ("d", "apple", "other"),
        ):
            store.put(("docs",), key, {"text": text, "kind": kind})
        filtered = await store.asearch(
            ("docs",), query="apple", filter={"kind": "fruit"}, limit=2
        )
        paged = await store.asearch(
            ("docs",), query="apple", filter={"kind": "fruit"}, limit=1, offset=1
        )
        return {"filtered": _scored(filtered), "paged": _scored(paged)}

    return asyncio.run(scenario())


@case("store: async put, get and search", "store")
def async_ops(engine):
    async def scenario():
        store = engine.InMemoryStore()
        await store.aput(("n",), "a", {"v": 1})
        item = await store.aget(("n",), "a")
        found = await store.asearch(("n",))
        return {"item": _item(item), "found": _items(found)}

    return asyncio.run(scenario())


@case("store: get_store inside a node", "store")
def get_store_in_node(engine):
    store = engine.InMemoryStore()
    store.put(("notes",), "k", {"text": "hello"})

    def node(state):
        active = engine.get_store()
        return {"value": active.get(("notes",), "k").value["text"]}

    graph = engine.StateGraph(StoreState)
    graph.add_node("read", node)
    graph.add_edge(engine.START, "read")
    graph.add_edge("read", engine.END)
    app = graph.compile(store=store)
    return app.invoke({"value": ""})


@case("store: get_store outside a run", "store")
def get_store_outside(engine):
    try:
        engine.get_store()
    except Exception as error:  # noqa: BLE001
        return {"error": f"{type(error).__name__}: {error}"}
    return {"error": None}