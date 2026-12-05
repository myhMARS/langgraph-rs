"""Dynamic and static interrupt parity cases."""
from __future__ import annotations

from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class InterruptState(TypedDict, total=False):
    log: Annotated[list, lambda left, right: left + right]
    answer: str
    value: int


def _cfg(tag):
    return {"configurable": {"thread_id": tag}}


def _build(engine, node, *, compile_kwargs=None, name="ask", state=None):
    state = state or InterruptState
    graph = engine.StateGraph(state)
    graph.add_node(name, node)
    graph.add_edge(engine.START, name)
    graph.add_edge(name, engine.END)
    return graph.compile(checkpointer=engine.InMemorySaver(), **(compile_kwargs or {}))


def _pause(result):
    payload = dict(result) if isinstance(result, dict) else {"return": result}
    interrupts = observe.value(payload.get("__interrupt__"))
    if isinstance(interrupts, list):
        # Concurrent tasks do not promise an order across tasks.
        interrupts = sorted(interrupts, key=repr)
    return {
        "values": observe.value({k: v for k, v in payload.items() if k != "__interrupt__"}),
        "interrupts": interrupts,
    }


@case("interrupt: Interrupt objects are dataclasses", "interrupts")
def interrupt_dataclass(engine):
    import dataclasses

    value = engine.Interrupt("payload", "int-1")
    return {
        "is_dataclass": dataclasses.is_dataclass(value),
        "fields": [field.name for field in dataclasses.fields(value)],
        "asdict": dataclasses.asdict(value),
    }


@case("interrupt: invoke returns the pause payload", "interrupts")
def invoke_pause(engine):
    app = _build(engine, lambda state: engine.interrupt({"question": "name"}))
    cfg = _cfg("int-basic")
    result = app.invoke({"log": []}, cfg)
    return {
        "result": _pause(result),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("interrupt: resume a deeply nested interrupt", "interrupts")
def resume_deeply_nested(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    graph = engine.StateGraph(State)
    graph.add_node("pause", pause)
    graph.add_edge(engine.START, "pause")
    graph.add_edge("pause", engine.END)
    compiled = graph.compile()
    for level in range(2, 0, -1):
        wrapper = engine.StateGraph(State)
        wrapper.add_node(f"n{level}", compiled)
        wrapper.add_edge(engine.START, f"n{level}")
        wrapper.add_edge(f"n{level}", engine.END)
        compiled = wrapper.compile(
            checkpointer=engine.InMemorySaver() if level == 1 else None
        )

    cfg = {"configurable": {"thread_id": "deep-resume"}}
    paused = compiled.invoke({"value": 1}, cfg)
    final = compiled.invoke(engine.Command(resume=42), cfg)
    return {
        "paused": bool(paused.get("__interrupt__")),
        "final": observe.value(final),
        "history": len(list(compiled.get_state_history(cfg))),
    }


@case("interrupt: resume continues the node", "interrupts")
def resume(engine):
    def node(state):
        answer = engine.interrupt({"question": "name"})
        return {"answer": answer, "log": [f"answered:{answer}"]}

    app = _build(engine, node)
    cfg = _cfg("int-resume")
    first = app.invoke({"log": []}, cfg)
    second = app.invoke(engine.Command(resume="alice"), cfg)
    return {
        "pause": _pause(first),
        "final": observe.value(second),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("interrupt: the node replays from the start on resume", "interrupts")
def node_replay(engine):
    calls = []

    def node(state):
        calls.append(len(calls))
        answer = engine.interrupt({"question": "name"})
        return {"answer": answer}

    app = _build(engine, node)
    cfg = _cfg("int-replay")
    app.invoke({}, cfg)
    app.invoke(engine.Command(resume="x"), cfg)
    return {"calls": observe.value(calls)}


@case("interrupt: two calls in one node pause twice", "interrupts")
def two_in_one_node(engine):
    def node(state):
        first = engine.interrupt({"question": "first"})
        second = engine.interrupt({"question": "second"})
        return {"answer": f"{first}/{second}"}

    app = _build(engine, node)
    cfg = _cfg("int-two-calls")
    one = app.invoke({}, cfg)
    two = app.invoke(engine.Command(resume="a"), cfg)
    three = app.invoke(engine.Command(resume="b"), cfg)
    return {
        "first": _pause(one),
        "second": _pause(two),
        "final": observe.value(three),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("interrupt: parallel nodes collect two interrupts", "interrupts")
def parallel_interrupts(engine):
    graph = engine.StateGraph(InterruptState)
    graph.add_node(
        "a", lambda state: {"answer": engine.interrupt({"from": "a"})}
    )
    graph.add_node(
        "b", lambda state: {"log": [engine.interrupt({"from": "b"})]}
    )
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("int-parallel")
    paused = app.invoke({"log": []}, cfg)
    interrupts = paused.get("__interrupt__") or ()
    by_value = {}
    for item in interrupts:
        by_value[item.value["from"]] = item.id
    final = app.invoke(
        engine.Command(resume={by_value["a"]: "A", by_value["b"]: "B"}), cfg
    )
    return {
        "pause": _pause(paused),
        "final": observe.value(final),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("interrupt: resume payload may be falsy", "interrupts")
def resume_falsy(engine):
    def node(state):
        answer = engine.interrupt({"question": "optional"})
        return {"answer": repr(answer)}

    results = []
    for index, payload in enumerate([False, 0, "", {}]):
        app = _build(engine, node)
        cfg = _cfg(f"int-falsy-{index}")
        app.invoke({}, cfg)
        results.append(observe.value(app.invoke(engine.Command(resume=payload), cfg)))
    return results


@case("interrupt: interrupt_before pauses before the node", "interrupts")
def interrupt_before(engine):
    app = _build(
        engine,
        lambda state: {"value": 1},
        compile_kwargs={"interrupt_before": ["ask"]},
    )
    cfg = _cfg("int-before")
    paused = app.invoke({"value": 0}, cfg)
    snapshot = observe.snapshot(app.get_state(cfg))
    final = app.invoke(None, cfg)
    return {"pause": _pause(paused), "state": snapshot, "final": observe.value(final)}


@case("interrupt: interrupt_after pauses after the node", "interrupts")
def interrupt_after(engine):
    app = _build(
        engine,
        lambda state: {"value": 1},
        compile_kwargs={"interrupt_after": ["ask"]},
    )
    cfg = _cfg("int-after")
    paused = app.invoke({"value": 0}, cfg)
    snapshot = observe.snapshot(app.get_state(cfg))
    final = app.invoke(None, cfg)
    return {"pause": _pause(paused), "state": snapshot, "final": observe.value(final)}


@case("interrupt: update_state while paused, then resume", "interrupts")
def update_while_paused(engine):
    def node(state):
        answer = engine.interrupt({"question": "name"})
        return {"answer": f"{state.get('answer', '')}/{answer}"}

    app = _build(engine, node)
    cfg = _cfg("int-update")
    app.invoke({"log": []}, cfg)
    app.update_state(cfg, {"answer": "edited"})
    final = app.invoke(engine.Command(resume="resumed"), cfg)
    return {"final": observe.value(final), "state": observe.snapshot(app.get_state(cfg))}


@case("interrupt: response_schema accepts a valid resume", "interrupts")
def response_schema_valid(engine):
    schema = {
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
    }

    def node(state):
        answer = engine.interrupt({"question": "name"}, response_schema=schema)
        return {"answer": answer["name"]}

    app = _build(engine, node)
    cfg = _cfg("int-schema-ok")
    paused = app.invoke({}, cfg)
    final = app.invoke(engine.Command(resume={"name": "alice"}), cfg)
    return {"pause": _pause(paused), "final": observe.value(final)}


@case("interrupt: response_schema rejects an invalid resume", "interrupts")
def response_schema_invalid(engine):
    schema = {
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
    }

    def node(state):
        return {"answer": engine.interrupt({"question": "name"}, response_schema=schema)}

    app = _build(engine, node)
    cfg = _cfg("int-schema-bad")
    app.invoke({}, cfg)
    return observe.value(app.invoke(engine.Command(resume={"name": 42}), cfg))


@case("interrupt: interrupt value payloads are preserved", "interrupts")
def interrupt_payloads(engine):
    payloads = [None, "text", 7, [1, 2], {"nested": {"x": 1}}]
    results = []
    for index, payload in enumerate(payloads):
        app = _build(engine, lambda state, payload=payload: engine.interrupt(payload))
        cfg = _cfg(f"int-payload-{index}")
        paused = app.invoke({}, cfg)
        results.append(_pause(paused))
    return results


@case("interrupt: a resume runs with the resume call's context", "interrupts")
def resume_context(engine):
    class Context(TypedDict, total=False):
        user: str

    def node(state, runtime):
        engine.interrupt("q")
        return {"log": [repr(runtime.context)]}

    graph = engine.StateGraph(InterruptState, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("int-context-resume")
    app.invoke({"log": []}, cfg, context={"user": "ada"})
    return observe.value(app.invoke(engine.Command(resume="x"), cfg))


@case("interrupt: a paused task carries id, name, path and interrupts", "interrupts")
def paused_task_shape(engine):
    app = _build(engine, lambda state: engine.interrupt("question"))
    cfg = _cfg("int-task")
    app.invoke({}, cfg)
    return observe.snapshot(app.get_state(cfg))


@case("interrupt: history rows at a pause", "interrupts")
def pause_history(engine):
    app = _build(engine, lambda state: engine.interrupt("question"))
    cfg = _cfg("int-history")
    app.invoke({}, cfg)
    return observe.history(app, cfg)


@case("interrupt: a subgraph pauses the parent and resumes", "interrupts")
def subgraph_interrupt(engine):
    class State(TypedDict, total=False):
        value: int
        answer: object

    def inner(state):
        return {"answer": engine.interrupt({"question": "name"})}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("ask", inner)
    child_graph.add_edge(engine.START, "ask")
    child_graph.add_edge("ask", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_node("after", lambda state: {"value": 10})
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", "after")
    parent.add_edge("after", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = {"configurable": {"thread_id": "subgraph-interrupt"}}
    first = app.invoke({"value": 0}, cfg)
    second = app.invoke(engine.Command(resume="Ada"), cfg)
    return {
        "paused": observe.value(first),
        "resumed": observe.value(second),
        "state": observe.value(app.get_state(cfg).values),
    }


@case("interrupt: a resumed subgraph can route the parent", "interrupts")
def resumed_subgraph_parent_command(engine):
    class State(TypedDict, total=False):
        value: int

    def inner(state):
        answer = engine.interrupt("name")
        return engine.Command(
            goto="after", graph=engine.Command.PARENT, update={"value": len(answer)}
        )

    child_graph = engine.StateGraph(State)
    child_graph.add_node("inner", inner)
    child_graph.add_edge(engine.START, "inner")
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_node("after", lambda state: {"value": state["value"] * 2})
    parent.add_edge(engine.START, "child")
    parent.add_edge("after", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = {"configurable": {"thread_id": "subgraph-parent-command"}}
    first = app.invoke({"value": 1}, cfg)
    second = app.invoke(engine.Command(resume="Ada"), cfg)
    return {"paused": observe.value(first), "resumed": observe.value(second)}


@case("interrupt: Command(resume=..., update=...) merges writes", "interrupts")
def resume_with_update(engine):
    def node(state):
        answer = engine.interrupt({"question": "name"})
        return {"answer": f"{answer}:{state.get('value', 0)}"}

    app = _build(engine, node)
    cfg = _cfg("int-update-resume")
    app.invoke({"value": 1}, cfg)
    final = app.invoke(engine.Command(resume="x", update={"value": 9}), cfg)
    return {"final": observe.value(final), "state": observe.snapshot(app.get_state(cfg))}