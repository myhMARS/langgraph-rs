"""Channel semantics through graph state schemas."""
from __future__ import annotations

import operator
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


def _cfg(thread="t"):
    return {"configurable": {"thread_id": thread}}


def _run(engine, channels, nodes, input_value, *, saver=True):
    State = TypedDict("State", channels)
    graph = engine.StateGraph(State)
    for name, fn in nodes:
        graph.add_node(name, fn)
    graph.add_edge(engine.START, nodes[0][0])
    for (left, _), (right, _) in zip(nodes, nodes[1:]):
        graph.add_edge(left, right)
    graph.add_edge(nodes[-1][0], engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver() if saver else None)
    cfg = _cfg() if saver else None
    result = app.invoke(input_value, cfg)
    return app, result, cfg


@case("channel: LastValue keeps the last write", "channels")
def last_value(engine):
    app, result, cfg = _run(
        engine,
        {"value": int},
        [("a", lambda s: {"value": 1}), ("b", lambda s: {"value": 2})],
        {"value": 0},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: LastValue rejects two writes in one superstep", "channels")
def last_value_concurrent(engine):
    State = TypedDict("State", {"value": int})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("channel: Topic accumulates across supersteps", "channels")
def topic_accumulate(engine):
    app, result, cfg = _run(
        engine,
        {"log": Annotated[list, engine.Topic(str)]},
        [("a", lambda s: {"log": ["a"]}), ("b", lambda s: {"log": ["b"]})],
        {"log": []},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: Topic(accumulate=False) only exposes the current step", "channels")
def topic_current(engine):
    app, result, cfg = _run(
        engine,
        {"log": Annotated[list, engine.Topic(str, accumulate=False)]},
        [("a", lambda s: {"log": ["a"]}), ("b", lambda s: {"log": ["b"]})],
        {"log": []},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: Topic flattens a list write", "channels")
def topic_flatten(engine):
    State = TypedDict("State", {"log": Annotated[list, engine.Topic(str)]})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"log": ["x", "y"]})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    return observe.value(graph.compile().invoke({"log": []}))


@case("channel: BinaryOperatorAggregate add defaults to 0", "channels")
def binop_add(engine):
    app, result, cfg = _run(
        engine,
        {"total": Annotated[int, operator.add]},
        [("a", lambda s: {"total": 2}), ("b", lambda s: {"total": 3})],
        {},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: BinaryOperatorAggregate list append", "channels")
def binop_list(engine):
    State = TypedDict("State", {"items": Annotated[list, operator.add]})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"items": [1]})
    graph.add_node("b", lambda s: {"items": [2]})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"items": []}))


@case("channel: custom reducer sees old and new values", "channels")
def custom_reducer(engine):
    calls = []

    def reducer(old, new):
        calls.append([old, new])
        return old + new + 10

    State = TypedDict("State", {"value": Annotated[int, reducer]})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", engine.END)
    result = graph.compile().invoke({"value": 0})
    return {"result": observe.value(result), "calls": observe.value(calls)}


@case("channel: EphemeralValue is cleared after the step", "channels")
def ephemeral(engine):
    app, result, cfg = _run(
        engine,
        {"value": Annotated[object, engine.EphemeralValue(object)]},
        [("a", lambda s: {"value": "a"}), ("b", lambda s: {"value": "b"})],
        {"value": None},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: EphemeralValue(guard=False) accepts several writes", "channels")
def ephemeral_no_guard(engine):
    State = TypedDict("State", {"value": Annotated[object, engine.EphemeralValue(object, guard=False)]})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("channel: EphemeralValue(guard=True) rejects several writes", "channels")
def ephemeral_guard(engine):
    State = TypedDict("State", {"value": Annotated[object, engine.EphemeralValue(object)]})
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("channel: UntrackedValue is not checkpointed", "channels")
def untracked(engine):
    app, result, cfg = _run(
        engine,
        {"value": int, "scratch": Annotated[object, engine.UntrackedValue(object)]},
        [("a", lambda s: {"value": 1, "scratch": "x"})],
        {"value": 0},
    )
    return {
        "result": observe.value(result),
        "history": observe.history(app, cfg),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("channel: AnyValue has no validation", "channels")
def any_value(engine):
    app, result, cfg = _run(
        engine,
        {"value": Annotated[object, engine.AnyValue(object)]},
        [("a", lambda s: {"value": {"nested": [1, 2]}}), ("b", lambda s: {"value": "text"})],
        {"value": 0},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: LastValueAfterFinish only publishes at the end", "channels")
def last_value_after_finish(engine):
    seen = []

    def a(state):
        seen.append(state.get("final"))
        return {"final": "a"}

    def b(state):
        seen.append(state.get("final"))
        return {"value": 1}

    app, result, cfg = _run(
        engine,
        {"value": int, "final": Annotated[object, engine.LastValueAfterFinish(object)]},
        [("a", a), ("b", b)],
        {"value": 0},
    )
    return {
        "seen": observe.value(seen),
        "result": observe.value(result),
        "history": observe.history(app, cfg),
    }


@case("channel: DeltaChannel accumulates and snapshots", "channels")
def delta_channel(engine):
    app, result, cfg = _run(
        engine,
        {"items": Annotated[list, engine.DeltaChannel(operator.add, snapshot_frequency=2)]},
        [
            ("a", lambda s: {"items": [1]}),
            ("b", lambda s: {"items": [2]}),
            ("c", lambda s: {"items": [3]}),
            ("d", lambda s: {"items": [4]}),
        ],
        {"items": []},
    )
    return {"result": observe.value(result), "history": observe.history(app, cfg)}


@case("channel: NamedBarrierValue waits for every name", "channels")
def named_barrier(engine):
    State = TypedDict(
        "State",
        {"gate": Annotated[object, engine.NamedBarrierValue(str, {"a", "b"})], "log": Annotated[list, operator.add]},
    )
    graph = engine.StateGraph(State)
    graph.add_node("a", lambda s: {"gate": "a", "log": ["a"]})
    graph.add_node("b", lambda s: {"gate": "b", "log": ["b"]})
    graph.add_node("after", lambda s: {"log": ["after"]})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", "after")
    graph.add_edge("b", "after")
    graph.add_edge("after", engine.END)
    return observe.value(graph.compile().invoke({"log": []}))


@case("channel: reducer default appears in a snapshot before any write", "channels")
def reducer_default_snapshot(engine):
    State = TypedDict("State", {"items": Annotated[list, operator.add]})
    graph = engine.StateGraph(State)
    graph.add_node("n", lambda s: {})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg()
    app.invoke({}, cfg)
    return observe.history(app, cfg)

@case("channel: DeltaChannel protocol round-trip", "channels")
def delta_protocol(engine):
    channel = engine.DeltaChannel(lambda state, writes: state + writes, list)
    before = channel.is_available()
    updated = channel.update([[1, 2]])
    first = channel.get()
    channel.update([[3]])
    second = channel.get()
    return {
        "before": before,
        "updated": updated,
        "first": observe.value(first),
        "second": observe.value(second),
    }
