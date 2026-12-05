"""Runtime policies: retries, caching, durability, `Send` and `Command` routing."""
from __future__ import annotations

import asyncio
import operator
import time
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class RuntimeState(TypedDict, total=False):
    value: int
    stamp: str
    results: Annotated[list, operator.add]


def _cache(engine):
    if engine.name == "langgraph":
        from langgraph.cache.memory import InMemoryCache
    else:
        from langgraph_rs.cache.memory import InMemoryCache
    return InMemoryCache()


class _Flaky(Exception):
    """An exception LangGraph's default retry predicate retries."""


@case("runtime: compile store identity is preserved", "runtime")
def store_identity(engine):
    class State(TypedDict, total=False):
        value: int

    store = engine.InMemoryStore()
    seen: dict[str, Any] = {}

    def node(state, runtime, store):
        seen["runtime"] = runtime.store
        seen["parameter"] = store
        return {}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(store=store)
    app.invoke({"value": 1})
    return {
        "app_store": app.store is store,
        "runtime_store": seen["runtime"] is store,
        "parameter_store": seen["parameter"] is store,
    }


@case("runtime: a default retry policy does not retry ValueError", "runtime")
def retry_policy(engine):
    attempts = {"count": 0}

    def node(state):
        attempts["count"] += 1
        raise ValueError("retry me")

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, retry_policy=engine.RetryPolicy(max_attempts=3))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    try:
        graph.compile().invoke({"value": 0})
        outcome = None
    except Exception as exc:  # noqa: BLE001 - compared by shape
        outcome = type(exc).__name__
    return {"outcome": outcome, "attempts": attempts["count"]}


@case("runtime: a retry policy retries a custom exception", "runtime")
def retry_success(engine):
    attempts = {"count": 0}

    def node(state):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise _Flaky("retry me")
        return {"value": state["value"] + 1}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, retry_policy=engine.RetryPolicy(max_attempts=3))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return {
        "result": observe.value(graph.compile().invoke({"value": 0})),
        "attempts": attempts["count"],
    }


@case("runtime: retry exhaustion surfaces the error", "runtime")
def retry_exhaustion(engine):
    attempts = {"count": 0}

    def node(state):
        attempts["count"] += 1
        raise ValueError("always")

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, retry_policy=engine.RetryPolicy(max_attempts=2))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    error = None
    try:
        graph.compile().invoke({"value": 0})
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    return {"error": error, "attempts": attempts["count"]}


@case("runtime: a cache policy reuses a node result", "runtime")
def cache_policy(engine):
    calls = {"count": 0}

    def node(state):
        calls["count"] += 1
        return {"value": state["value"] * 2}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, cache_policy=engine.CachePolicy(ttl=60))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(cache=_cache(engine))
    first = observe.value(app.invoke({"value": 2}))
    second = observe.value(app.invoke({"value": 2}))
    return {"first": first, "second": second, "calls": calls["count"]}


@case("runtime: durability modes keep the final state", "runtime")
def durability_modes(engine):
    results = {}
    for mode in ("sync", "async", "exit"):
        graph = engine.StateGraph(RuntimeState)
        graph.add_node("n", lambda state: {"value": state["value"] + 1})
        graph.add_edge(engine.START, "n")
        graph.add_edge("n", engine.END)
        app = graph.compile(checkpointer=engine.InMemorySaver())
        cfg = {"configurable": {"thread_id": f"durability-{mode}"}}
        result = app.invoke({"value": 0}, cfg, durability=mode)
        results[mode] = {
            "result": observe.value(result),
            "state": observe.value(app.get_state(cfg).values),
            "history": len(list(app.get_state_history(cfg))),
        }
    return results


@case("runtime: a cache key_func controls the node cache", "runtime")
def cache_key_func(engine):
    calls = {"count": 0}

    def node(state):
        calls["count"] += 1
        return {"value": state["value"] + 1}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node(
        "n",
        node,
        cache_policy=engine.CachePolicy(ttl=60, key_func=lambda state: str(state.get("stamp"))),
    )
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(cache=_cache(engine))
    first = observe.value(app.invoke({"value": 1, "stamp": "a"}))
    second = observe.value(app.invoke({"value": 50, "stamp": "a"}))
    third = observe.value(app.invoke({"value": 1, "stamp": "b"}))
    return {"first": first, "second": second, "third": third, "calls": calls["count"]}


@case("runtime: execution_info.node_attempt counts retries", "runtime")
def attempt_counter(engine):
    attempts = []
    first_times = []

    def node(state, runtime):
        attempts.append(runtime.execution_info.node_attempt)
        first_times.append(runtime.execution_info.node_first_attempt_time)
        if len(attempts) < 3:
            raise _Flaky("boom")
        return {"value": 3}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, retry_policy=engine.RetryPolicy(max_attempts=3))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    output = app.invoke({"value": 0})
    return {
        "attempts": attempts,
        "first_time_stable": len(set(first_times)) == 1,
        "first_time_numeric": isinstance(first_times[0], float),
        "state": observe.value(output),
    }


@case("runtime: heartbeat refreshes the idle timeout", "runtime")
def heartbeat_extends_idle_timeout(engine):
    async def node(state, runtime):
        for _ in range(4):
            await asyncio.sleep(0.08)
            runtime.heartbeat()
        return {"value": 1}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("n", node, timeout=engine.TimeoutPolicy(idle_timeout=0.25))
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(asyncio.run(graph.compile().ainvoke({"value": 0})))


@case("runtime: a node timeout surfaces", "runtime")
def node_timeout(engine):
    def slow(state):
        time.sleep(0.5)
        return {"value": 1}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("slow", slow, timeout=0.05)
    graph.add_edge(engine.START, "slow")
    graph.add_edge("slow", engine.END)
    try:
        graph.compile().invoke({"value": 0})
    except Exception as error:  # noqa: BLE001
        return {
            "type": type(error).__name__,
            "mentions_timeout": "timeout" in str(error).lower()
            or "timed out" in str(error).lower(),
        }
    return None


@case("runtime: Send fans out to parallel tasks", "runtime")
def send_fanout(engine):
    def fan(state):
        return [engine.Send("worker", {"i": index}) for index in range(3)]

    def worker(state):
        return {"results": [state["i"]]}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("worker", worker)
    graph.add_conditional_edges(engine.START, fan, ["worker"])
    graph.add_edge("worker", engine.END)
    output = graph.compile().invoke({"results": []})
    return sorted(output["results"])


@case("runtime: Command routes and updates", "runtime")
def command_routing(engine):
    def first(state):
        return engine.Command(goto="second", update={"value": state["value"] + 1})

    def second(state):
        return {"value": state["value"] * 10}

    graph = engine.StateGraph(RuntimeState)
    graph.add_node("first", first)
    graph.add_node("second", second)
    graph.add_edge(engine.START, "first")
    graph.add_edge("second", engine.END)
    return observe.value(graph.compile().invoke({"value": 1}))

@case("cache: BaseCache get/set/clear round-trip", "runtime")
def cache_protocol(engine):
    cache = engine.InMemoryCache()
    first = (("scope",), "one")
    second = (("scope",), "two")
    cache.set({first: ({"value": 1}, None), second: ({"value": 2}, 60)})
    before = cache.get([first, second, (("scope",), "missing")])
    cache.clear([("scope",)])
    after = cache.get([first, second])
    return {
        "keys": observe.value(before),
        "after_clear": observe.value(after),
    }
