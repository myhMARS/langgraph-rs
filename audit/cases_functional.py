"""Functional API (`@entrypoint` / `@task`) parity cases."""
from __future__ import annotations

from audit import observe
from audit.harness import case


def _cache(engine):
    if engine.name == "langgraph":
        from langgraph.cache.memory import InMemoryCache
    else:
        from langgraph_rs.cache.memory import InMemoryCache
    return InMemoryCache()


@case("functional: stream modes and history match", "functional")
def functional_streams_and_history(engine):
    @engine.task
    def add(a, b):
        return a + b

    @engine.entrypoint(checkpointer=engine.InMemorySaver())
    def ep(x):
        return add(x, 4).result()

    cfg = {"configurable": {"thread_id": "streams"}}
    app = ep
    result = {
        "updates": observe.chunks(app.stream(3, cfg, stream_mode="updates")),
        "values": observe.chunks(app.stream(3, cfg, stream_mode="values")),
        "default": observe.chunks(app.stream(3, cfg)),
        "history": [
            {
                "values": observe.value(snapshot.values),
                "step": snapshot.metadata.get("step"),
                "next": observe.value(snapshot.next),
            }
            for snapshot in app.get_state_history(cfg)
        ],
    }
    return result


@case("functional: entrypoint returns a value", "functional")
def entrypoint_value(engine):
    @engine.entrypoint()
    def work(state):
        return {"value": state["value"] + 1}

    return {
        "result": observe.value(work.invoke({"value": 1})),
    }


@case("functional: parallel tasks resolve futures", "functional")
def parallel_tasks(engine):
    @engine.task()
    def add(left, right):
        return left + right

    @engine.entrypoint()
    def work(state):
        first = add(state["value"], 1)
        second = add(state["value"], 2)
        return {"value": first.result() + second.result()}

    return observe.value(work.invoke({"value": 10}))


@case("functional: entrypoint can interrupt and resume", "functional")
def functional_interrupt(engine):
    @engine.entrypoint(checkpointer=engine.InMemorySaver())
    def work(state):
        answer = engine.interrupt({"question": "name"})
        return {"value": answer}

    cfg = {"configurable": {"thread_id": "functional-interrupt"}}
    first = observe.value(work.invoke({"value": 0}, cfg))
    resumed = observe.value(work.invoke(engine.Command(resume="Ada"), cfg))
    return {
        "paused": first,
        "resumed": resumed,
        "state": observe.value(work.get_state(cfg).values),
    }


@case("functional: entrypoint keeps previous state", "functional")
def previous_state(engine):
    @engine.entrypoint(checkpointer=engine.InMemorySaver())
    def work(state):
        return {"value": state.get("value", 0) + 1}

    cfg = {"configurable": {"thread_id": "functional-previous"}}
    work.invoke({"value": 1}, cfg)
    second = work.invoke({"value": 5}, cfg)
    return {
        "second": observe.value(second),
        "state": observe.value(work.get_state(cfg).values),
    }


@case("functional: a task retries", "functional")
def task_retry(engine):
    attempts = {"count": 0}

    @engine.task(retry_policy=engine.RetryPolicy(max_attempts=3))
    def flaky(value):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise ValueError("try again")
        return value + 1

    @engine.entrypoint()
    def work(state):
        return {"value": flaky(state["value"]).result()}

    return {
        "result": observe.value(work.invoke({"value": 1})),
        "attempts": attempts["count"],
    }


@case("functional: entrypoint.final decouples result and saved state", "functional")
def entrypoint_final(engine):
    @engine.entrypoint(checkpointer=engine.InMemorySaver())
    def work(number, *, previous=None):
        previous = previous or 0
        return engine.entrypoint.final(value={"previous": previous}, save=2 * number)

    cfg = {"configurable": {"thread_id": "functional-final"}}
    first = observe.value(work.invoke(3, cfg))
    state1 = observe.value(work.get_state(cfg).values)
    second = observe.value(work.invoke(1, cfg))
    state2 = observe.value(work.get_state(cfg).values)
    return {"first": first, "state1": state1, "second": second, "state2": state2}


@case("functional: previous carries the last return value", "functional")
def previous_value(engine):
    @engine.entrypoint(checkpointer=engine.InMemorySaver())
    def work(number, *, previous=None):
        return {"seen": number, "previous": previous}

    cfg = {"configurable": {"thread_id": "functional-previous-value"}}
    first = observe.value(work.invoke(3, cfg))
    second = observe.value(work.invoke(5, cfg))
    return {
        "first": first,
        "second": second,
        "state": observe.value(work.get_state(cfg).values),
    }


@case("functional: a task cache policy reuses results", "functional")
def task_cache(engine):
    calls = {"count": 0}

    @engine.task(cache_policy=engine.CachePolicy(ttl=60))
    def double(value):
        calls["count"] += 1
        return value * 2

    @engine.entrypoint(cache=_cache(engine))
    def work(state):
        return {"value": double(state["value"]).result()}

    first = observe.value(work.invoke({"value": 3}))
    second = observe.value(work.invoke({"value": 3}))
    third = observe.value(work.invoke({"value": 4}))
    return {
        "first": first,
        "second": second,
        "third": third,
        "calls": calls["count"],
    }


@case("functional: an entrypoint cache policy reuses the result", "functional")
def entrypoint_cache(engine):
    calls = {"count": 0}

    @engine.task
    def double(value):
        calls["count"] += 1
        return value * 2

    @engine.entrypoint(
        cache=_cache(engine), cache_policy=engine.CachePolicy(ttl=60)
    )
    def work(state):
        return {"value": double(state["value"]).result()}

    first = observe.value(work.invoke({"value": 3}))
    second = observe.value(work.invoke({"value": 3}))
    third = observe.value(work.invoke({"value": 4}))
    return {
        "first": first,
        "second": second,
        "third": third,
        "calls": calls["count"],
    }


@case("functional: task cache works with a checkpointer", "functional")
def task_cache_with_checkpointer(engine):
    calls = {"count": 0}

    @engine.task(cache_policy=engine.CachePolicy(ttl=60))
    def double(value):
        calls["count"] += 1
        return value * 2

    @engine.entrypoint(checkpointer=engine.InMemorySaver(), cache=_cache(engine))
    def work(state):
        return {"value": double(state["value"]).result()}

    cfg = {"configurable": {"thread_id": "functional-cache-checkpoint"}}
    first = observe.value(work.invoke({"value": 3}, cfg))
    second = observe.value(work.invoke({"value": 3}, cfg))
    third = observe.value(work.invoke({"value": 4}, cfg))
    return {
        "first": first,
        "second": second,
        "third": third,
        "calls": calls["count"],
        "state": observe.value(work.get_state(cfg).values),
    }


@case("functional: a task error surfaces", "functional")
def task_error(engine):
    @engine.task()
    def fail(value):
        raise ValueError(f"bad {value}")

    @engine.entrypoint()
    def work(state):
        return {"value": fail(state["value"]).result()}

    try:
        work.invoke({"value": 1})
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"
    return None
