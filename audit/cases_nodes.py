"""Node-level features: managed values, per-node input schemas, error handlers, context."""
from __future__ import annotations

import operator
from dataclasses import dataclass
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class ManagedState(TypedDict, total=False):
    remaining_steps: "object"
    is_last_step: "object"
    log: Annotated[list, operator.add]


class FullState(TypedDict, total=False):
    a: int
    b: str
    seen: list


class SubState(TypedDict, total=False):
    a: int


class HandlerState(TypedDict, total=False):
    value: int
    seen: dict


@dataclass
class Context:
    user: str


def _runtime(engine):
    if engine.name == "langgraph":
        from langgraph.runtime import get_runtime
    else:
        from langgraph_rs.runtime import get_runtime
    return get_runtime


@case("node: managed remaining_steps and is_last_step", "nodes")
def managed_values(engine):
    # A class statement would evaluate `engine.RemainingSteps` in module globals; build the
    # TypedDict from the live annotations instead.
    State = TypedDict(
        "State",
        {
            "remaining_steps": engine.RemainingSteps,
            "is_last_step": engine.IsLastStep,
            "log": Annotated[list, operator.add],
        },
        total=False,
    )

    def step(state):
        return {"log": [(state.get("remaining_steps"), state.get("is_last_step"))]}

    def route(state):
        remaining = state.get("remaining_steps")
        return "step" if isinstance(remaining, int) and remaining > 1 else engine.END

    graph = engine.StateGraph(State)
    graph.add_node("step", step)
    graph.add_edge(engine.START, "step")
    graph.add_conditional_edges("step", route, ["step", engine.END])
    output = graph.compile().invoke({"log": []}, {"recursion_limit": 5})
    return {"log": observe.value(output["log"])}


@case("node: config parameter is injected", "nodes")
def config_parameter(engine):
    class State(TypedDict, total=False):
        value: str

    def node(state, config):
        return {"value": str(config["configurable"].get("tag"))}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        graph.compile().invoke({"value": ""}, {"configurable": {"tag": "x"}})
    )


@case("node: store parameter is injected", "nodes")
def store_parameter(engine):
    class State(TypedDict, total=False):
        value: object

    store = engine.InMemoryStore()
    store.put(("notes",), "k", {"text": "hello"})

    def node(state, store):
        return {"value": store.get(("notes",), "k").value["text"]}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile(store=store).invoke({"value": None}))


@case("node: writer parameter streams custom chunks", "nodes")
def writer_parameter(engine):
    class State(TypedDict, total=False):
        value: int

    def node(state, writer):
        writer({"progress": 1})
        return {"value": 1}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    return {
        "custom": observe.chunks(app.stream({}, stream_mode="custom")),
        "value": observe.value(app.invoke({})),
    }


@case("node: runtime parameter is injected", "nodes")
def runtime_parameter(engine):
    class State(TypedDict, total=False):
        value: str

    def node(state, runtime):
        return {"value": runtime.context.user}

    graph = engine.StateGraph(State, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        graph.compile().invoke({"value": ""}, context=Context("ada"))
    )


@case("node: defer delays the node to the next superstep", "nodes")
def deferred_node(engine):
    class State(TypedDict, total=False):
        a: int
        seen: object

    def first(state):
        return {"a": 1}

    def second(state):
        return {"seen": state.get("a")}

    graph = engine.StateGraph(State)
    graph.add_node("first", first)
    graph.add_node("second", second, defer=True)
    graph.add_edge(engine.START, "first")
    graph.add_edge(engine.START, "second")
    graph.add_edge("first", engine.END)
    graph.add_edge("second", engine.END)
    return observe.value(graph.compile().invoke({}))


@case("node: input_schema limits the node input", "nodes")
def node_input_schema(engine):
    def node(state):
        return {"seen": sorted(state)}

    graph = engine.StateGraph(FullState)
    graph.add_node("n", node, input_schema=SubState)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile().invoke({"a": 1, "b": "x"}))


@case("node: error_handler runs instead of failing", "nodes")
def error_handler(engine):
    def failing(state):
        raise ValueError("boom")

    def handler(state):
        return {"value": -1, "seen": {"handled": True, "input": state}}

    graph = engine.StateGraph(HandlerState)
    graph.add_node("bad", failing, error_handler=handler)
    graph.add_edge(engine.START, "bad")
    graph.add_edge("bad", engine.END)
    return observe.value(graph.compile().invoke({"value": 1}))


@case("node: an error_handler that raises surfaces the error", "nodes")
def error_handler_raises(engine):
    def failing(state):
        raise ValueError("first")

    def handler(state):
        raise RuntimeError("handler failed")

    graph = engine.StateGraph(HandlerState)
    graph.add_node("bad", failing, error_handler=handler)
    graph.add_edge(engine.START, "bad")
    graph.add_edge("bad", engine.END)
    try:
        graph.compile().invoke({"value": 1})
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"
    return None


@case("node: runtime.execution_info reports the task", "nodes")
def execution_info(engine):
    class State(TypedDict, total=False):
        value: object

    def node(state, runtime):
        info = runtime.execution_info
        return {
            "value": {
                "attempt": info.node_attempt,
                "has_task": bool(info.task_id),
                "has_thread": info.thread_id is not None,
                "checkpoint_ns_has_node": ":" in (info.checkpoint_ns or ""),
                "heartbeat": callable(runtime.heartbeat),
            }
        }

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    return observe.value(
        app.invoke({"value": None}, {"configurable": {"thread_id": "execution-info"}})
    )


@case("node: get_runtime exposes the run context", "nodes")
def runtime_context(engine):
    get_runtime = _runtime(engine)

    def node(state):
        return {"a": get_runtime().context.user}

    graph = engine.StateGraph(FullState, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        graph.compile().invoke({"a": 0, "b": ""}, context=Context("ada"))
    )


@case("node: runtime context flows into a subgraph", "nodes")
def context_into_subgraph(engine):
    class State(TypedDict, total=False):
        value: str

    class Context(TypedDict, total=False):
        user: str

    def child_node(state, runtime):
        return {"value": runtime.context["user"]}

    child_graph = engine.StateGraph(State, context_schema=Context)
    child_graph.add_node("inner", child_node)
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State, context_schema=Context)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    return observe.value(
        parent.compile().invoke({"value": ""}, context={"user": "ada"})
    )


@case("node: get_store works inside a subgraph", "nodes")
def store_inside_subgraph(engine):
    class State(TypedDict, total=False):
        value: int

    def child_node(state):
        store = engine.get_store()
        store.put(("mem",), "k", {"v": 1})
        item = store.get(("mem",), "k")
        return {"value": item.value["v"] if item else 0}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("inner", child_node)
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    return observe.value(
        parent.compile(store=engine.InMemoryStore()).invoke({"value": 0})
    )


@case("node: dataclass context schema coerces the mapping", "nodes")
def dataclass_context(engine):
    from dataclasses import dataclass

    class State(TypedDict, total=False):
        value: str

    @dataclass
    class Context:
        user: str

    def node(state, runtime):
        return {"value": runtime.context.user}

    graph = engine.StateGraph(State, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        graph.compile().invoke({"value": ""}, context={"user": "ada"})
    )


@case("node: pydantic context schema coerces the mapping", "nodes")
def pydantic_context(engine):
    from pydantic import BaseModel

    class State(TypedDict, total=False):
        value: str

    class Context(BaseModel):
        user: str

    def node(state, runtime):
        return {"value": runtime.context.user}

    graph = engine.StateGraph(State, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        graph.compile().invoke({"value": ""}, context={"user": "ada"})
    )


@case("node: context keeps the caller's object identity", "nodes")
def context_identity(engine):
    class State(TypedDict, total=False):
        value: str

    class Context(TypedDict, total=False):
        seen: str

    def first(state, runtime):
        runtime.context["seen"] = "a"
        return {"value": "first"}

    def second(state, runtime):
        return {"value": runtime.context.get("seen", "missing")}

    graph = engine.StateGraph(State, context_schema=Context)
    graph.add_node("first", first)
    graph.add_node("second", second)
    graph.add_edge(engine.START, "first")
    graph.add_edge("first", "second")
    graph.add_edge("second", engine.END)
    context = {"seen": ""}
    result = graph.compile().invoke({"value": ""}, context=context)
    return {"result": observe.value(result), "caller_context": observe.value(context)}


@case("node: context defaults to None without context_schema", "nodes")
def runtime_context_default(engine):
    get_runtime = _runtime(engine)

    def node(state):
        return {"a": 1 if get_runtime().context is None else 0}

    graph = engine.StateGraph(FullState)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile().invoke({"a": 0, "b": ""}))

@case("send: a scalar arg reaches the node", "nodes")
def scalar_send(engine):
    class ScalarState(TypedDict, total=False):
        value: int

    def router(state):
        return [engine.Send("worker", 5)]

    def worker(state):
        return {"value": state if isinstance(state, int) else -1}

    graph = engine.StateGraph(ScalarState)
    graph.add_node("worker", worker)
    graph.add_conditional_edges(engine.START, router, ["worker"])
    graph.add_edge("worker", engine.END)
    app = graph.compile()
    return {
        "invoke": observe.value(app.invoke({})),
        "updates": observe.chunks(app.stream({}, stream_mode="updates")),
        "tasks": observe.chunks(app.stream({}, stream_mode="tasks")),
    }
