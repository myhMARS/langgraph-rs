"""Graph construction and state-schema parity cases."""
from __future__ import annotations

import dataclasses
import operator
import typing
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class TypedState(TypedDict):
    value: int


class SchemaState(TypedDict, total=False):
    value: int


class ReducerState(TypedDict):
    items: Annotated[list, operator.add]


class InputOnly(TypedDict):
    value: int


class OutputOnly(TypedDict):
    value: int


@dataclasses.dataclass
class DCState:
    value: int = 0


@dataclasses.dataclass
class DCReducerState:
    items: list = dataclasses.field(default_factory=list)


def _basic_graph(engine, state=TypedState, *, input_schema=None, output_schema=None):
    graph = engine.StateGraph(state, input_schema=input_schema, output_schema=output_schema)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": s["value"] + 1})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", engine.END)
    return graph.compile(checkpointer=engine.InMemorySaver())


def _cfg(thread="t"):
    return {"configurable": {"thread_id": thread}}


@case("typeddict: invoke returns state and records history", "graph")
def typeddict_invoke(engine):
    app = _basic_graph(engine)
    cfg = _cfg()
    result = app.invoke({"value": 0}, cfg)
    return {
        "result": observe.value(result),
        "state": observe.snapshot(app.get_state(cfg)),
        "history": observe.history(app, cfg),
    }


@case("typeddict: reducer merges parallel writes", "graph")
def typeddict_reducer(engine):
    graph = engine.StateGraph(ReducerState)
    graph.add_node("a", lambda s: {"items": ["a"]})
    graph.add_node("b", lambda s: {"items": ["b"]})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    app = graph.compile()
    return observe.value(app.invoke({"items": ["seed"]}))


@case("dataclass: node sees a dataclass instance", "graph")
def dataclass_state(engine):
    graph = engine.StateGraph(DCState)
    seen = []

    def node(state):
        seen.append(type(state).__name__)
        return {"value": state.value + 1}

    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    result = app.invoke(DCState(value=41))
    return {"seen": seen, "result": observe.value(result), "result_type": type(result).__name__}


@case("dataclass: Annotated reducer field", "graph")
def dataclass_reducer(engine):
    graph = engine.StateGraph(DCReducerState)
    graph.add_node("n", lambda s: {"items": ["x"]})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile().invoke({"items": ["seed"]}))


@case("pydantic: node sees a model instance", "graph")
def pydantic_state(engine):
    from pydantic import BaseModel

    class PState(BaseModel):
        value: int = 0

    graph = engine.StateGraph(PState)
    seen = []

    def node(state):
        seen.append(type(state).__name__)
        return {"value": state.value + 1}

    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    result = graph.compile().invoke(PState(value=41))
    return {"seen": seen, "result": observe.value(result), "result_type": type(result).__name__}


@case("untyped dict state: return replaces the state", "graph")
def untyped_dict(engine):
    graph = engine.StateGraph(dict)
    graph.add_node("n", lambda s: {"value": s.get("value", 0) + 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile().invoke({"value": 1, "extra": "kept?"}))


@case("unknown state key returned by a node", "graph")
def unknown_key(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1, "mystery": 2})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    return {"result": observe.value(app.invoke({"value": 0}))}


@case("input_schema limits the input keys", "graph")
def input_schema(engine):
    graph = _basic_graph(engine, input_schema=InputOnly)
    return observe.value(graph.invoke({"value": 0, "dropped": True}, _cfg()))


@case("output_schema limits the returned keys", "graph")
def output_schema(engine):
    graph = _basic_graph(engine, output_schema=OutputOnly)
    return observe.value(graph.invoke({"value": 0}, _cfg()))


@case("channel classes in an Annotated state schema", "graph")
def annotated_channel_state(engine):
    State = TypedDict(
        "State",
        {
            "value": Annotated[int, engine.LastValue(int)],
            "log": Annotated[list, engine.Topic(str)],
        },
    )

    graph = engine.StateGraph(State)
    graph.add_node("n", lambda s: {"value": 1, "log": ["x"]})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg()
    result = app.invoke({"value": 0}, cfg)
    return {"result": observe.value(result), "state": observe.snapshot(app.get_state(cfg))}


@case("unwritten reducer channel has its empty default", "graph")
def reducer_default(engine):
    graph = engine.StateGraph(ReducerState)
    graph.add_node("n", lambda s: {"items": []})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg()
    result = app.invoke({"items": []})
    return {"result": observe.value(result), "values": observe.value(app.get_state(cfg).values)}


@case("add_sequence builds the chain", "graph")
def add_sequence(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_sequence([("one", lambda s: {"value": 1}), ("two", lambda s: {"value": 2})])
    graph.add_edge(engine.START, "one")
    graph.add_edge("two", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("duplicate node name is rejected", "graph")
def duplicate_node(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1})
    graph.add_node("n", lambda s: {"value": 2})
    return "unreachable"


@case("edge from an unknown node is rejected", "graph")
def edge_from_unknown(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1})
    graph.add_edge("ghost", "n")
    return "unreachable"


@case("edge to an unknown node is rejected", "graph")
def edge_to_unknown(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", "ghost")
    return "unreachable"


@case("compile without an entry point is rejected", "graph")
def no_entry(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1})
    graph.add_edge("n", engine.END)
    return graph.compile()


@case("conditional route to an unknown node", "graph")
def conditional_unknown(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: {"value": 1})
    graph.add_edge(engine.START, "n")
    graph.add_conditional_edges("n", lambda s: "ghost")
    app = graph.compile()
    return observe.value(app.invoke({"value": 0}))


@case("conditional path_map maps route keys", "graph")
def conditional_path_map(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": s["value"] + 1})
    graph.add_edge(engine.START, "a")
    graph.add_conditional_edges("a", lambda s: "go", {"go": "b"})
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("recursion limit error", "graph")
def recursion_limit(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("loop", lambda s: {"value": s["value"] + 1})
    graph.add_edge(engine.START, "loop")
    graph.add_conditional_edges("loop", lambda s: "again")
    app = graph.compile()
    return observe.value(app.invoke({"value": 0}, {"recursion_limit": 3}))


@case("concurrent LastValue writes fail with InvalidUpdateError", "graph")
def concurrent_last_value(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", engine.END)
    graph.add_edge("b", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("node returning None is accepted", "graph")
def node_returns_none(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("n", lambda s: None)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("get_graph topology export", "graph")
def graph_export(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("a", lambda s: {"value": 1})
    graph.add_node("b", lambda s: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_conditional_edges("a", lambda s: "b", {"b": "b"})
    graph.add_edge("b", engine.END)
    compiled = graph.compile(name="audit_graph")
    exported = compiled.get_graph()
    return {
        "ascii": export_method(exported, "draw_ascii"),
        "mermaid": export_method(exported, "draw_mermaid"),
    }


def export_method(obj, name):
    method = getattr(obj, name, None)
    if method is None:
        return "<missing>"
    try:
        return method()
    except Exception as exc:  # noqa: BLE001
        return {"error": type(exc).__name__, "message": str(exc)}


@case("messages state with add_messages", "graph")
def messages_state(engine):
    from langchain_core.messages import AIMessage, HumanMessage

    add_messages = engine.add_messages
    State = TypedDict("State", {"messages": Annotated[list, add_messages]})

    graph = engine.StateGraph(State)

    def node(state):
        return {"messages": [AIMessage(content="reply", id="m2")]}

    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg()
    result = app.invoke({"messages": [HumanMessage(content="hi", id="m1")]}, cfg)
    return {"result": observe.value(result), "state": observe.snapshot(app.get_state(cfg))}


@case("node name may contain arbitrary characters", "graph")
def weird_node_name(engine):
    graph = engine.StateGraph(TypedState)
    graph.add_node("node with spaces & symbols", lambda s: {"value": 7})
    graph.add_edge(engine.START, "node with spaces & symbols")
    graph.add_edge("node with spaces & symbols", engine.END)
    return observe.value(graph.compile().invoke({"value": 0}))


@case("messagegraph: list in, message list out", "graph")
def message_graph(engine):
    from langchain_core.messages import AIMessage, HumanMessage

    graph = engine.MessageGraph()
    graph.add_node("n", lambda messages: [AIMessage(content="hi")])
    graph.set_entry_point("n")
    graph.set_finish_point("n")
    return observe.value(graph.compile().invoke([HumanMessage(content="u")]))


@case("subgraph: Command.PARENT routes in the parent", "graph")
def command_parent(engine):
    class State(TypedDict, total=False):
        value: int

    def inner(state):
        return engine.Command(
            goto="after", graph=engine.Command.PARENT, update={"value": state["value"] + 10}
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
    return observe.value(parent.compile().invoke({"value": 1}))


@case("graph: the builder exposes its schemas", "graph")
def builder_schemas(engine):
    class State(TypedDict, total=False):
        value: int

    class Input(TypedDict, total=False):
        value: int

    graph = engine.StateGraph(State, input_schema=Input)
    return {
        "state": graph.state_schema is State,
        "input": graph.input_schema is Input,
        "output": graph.output_schema is State,
        "context": graph.context_schema is None,
    }


@case("graph: Command goto can carry a Send", "graph")
def command_goto_send(engine):
    class State(TypedDict, total=False):
        value: int
        seen: Annotated[list, lambda left, right: (left or []) + (right or [])]

    def router(state):
        return engine.Command(
            update={"seen": ["r"]},
            goto=[engine.Send("worker", {"value": 5})],
        )

    def worker(state):
        return {"value": state.get("value", 0) * 2, "seen": ["w"]}

    graph = engine.StateGraph(State)
    graph.add_node("router", router)
    graph.add_node("worker", worker)
    graph.add_edge(engine.START, "router")
    graph.add_edge("worker", engine.END)
    return observe.value(graph.compile().invoke({"value": 1, "seen": []}))


@case("graph: Send routes into a subgraph", "graph")
def send_into_subgraph(engine):
    class State(TypedDict, total=False):
        value: int

    def route(state):
        return [engine.Send("child", {"value": 7})]

    def inner(state):
        return {"value": state["value"] + 1}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("inner", inner)
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    graph = engine.StateGraph(State)
    graph.add_node("router", lambda state: {})
    graph.add_node("child", child)
    graph.add_edge(engine.START, "router")
    graph.add_conditional_edges("router", route)
    graph.add_edge("child", engine.END)
    return observe.value(graph.compile().invoke({"value": 1}))


@case("graph: a subgraph may declare a different state schema", "graph")
def subgraph_different_schema(engine):
    class Parent(TypedDict, total=False):
        value: int
        query: str
        answer: int

    class Child(TypedDict, total=False):
        query: str
        answer: int

    def inner(state):
        return {"answer": len(state["query"])}

    child_graph = engine.StateGraph(Child)
    child_graph.add_node("inner", inner)
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    graph = engine.StateGraph(Parent)
    graph.add_node("child", child)
    graph.add_edge(engine.START, "child")
    graph.add_edge("child", engine.END)
    return observe.value(
        graph.compile().invoke({"value": 1, "query": "abc", "answer": 0})
    )


@case("graph: a compiled subgraph under a messages parent", "graph")
def subgraph_under_messages(engine):
    from langchain_core.messages import AIMessage

    def child_node(state):
        return {"messages": [AIMessage(content="child")]}

    child_graph = engine.StateGraph(engine.MessagesState)
    child_graph.add_node("inner", child_node)
    child_graph.set_entry_point("inner")
    child_graph.set_finish_point("inner")
    child = child_graph.compile()

    parent = engine.StateGraph(engine.MessagesState)
    parent.add_node("child", child)
    parent.set_entry_point("child")
    parent.set_finish_point("child")
    result = parent.compile().invoke({"messages": [AIMessage(content="parent")]})
    return [
        {
            "type": (
                message.get("type") or message.get("role")
                if isinstance(message, dict)
                else message.type
            ),
            "content": (
                message.get("content")
                if isinstance(message, dict)
                else message.content
            ),
        }
        for message in result["messages"]
    ]


@case("graph: get_graph(xray=True) expands subgraphs", "graph")
def xray_subgraphs(engine):
    class State(TypedDict, total=False):
        value: int

    def route(state):
        return "a" if state.get("value", 0) > 0 else "b"

    child_graph = engine.StateGraph(State)
    child_graph.add_node("router", lambda state: {"value": 1})
    child_graph.add_node("a", lambda state: {})
    child_graph.add_node("b", lambda state: {})
    child_graph.add_edge(engine.START, "router")
    child_graph.add_conditional_edges("router", route, {"a": "a", "b": "b"})
    child_graph.add_edge("a", engine.END)
    child_graph.add_edge("b", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    graph = parent.compile().get_graph(xray=True)
    return {
        "nodes": sorted(str(node) for node in graph.nodes),
        "names": {str(node.id): node.name for node in graph.nodes},
        "edges": sorted(
            (str(edge.source), str(edge.target), bool(edge.conditional))
            for edge in graph.edges
        ),
    }


@case("graph: get_graph xray accepts a depth", "graph")
def xray_depth(engine):
    class State(TypedDict, total=False):
        value: int

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("inner", lambda state: {"value": 1})
    grandchild_graph.add_edge(engine.START, "inner")
    grandchild_graph.add_edge("inner", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("sub", grandchild)
    child_graph.add_edge(engine.START, "sub")
    child_graph.add_edge("sub", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile()

    result = {}
    for depth in (1, 2, True):
        graph = app.get_graph(xray=depth)
        result[str(depth)] = {
            "nodes": sorted(str(node) for node in graph.nodes),
            "edges": sorted(
                (str(edge.source), str(edge.target)) for edge in graph.edges
            ),
        }
    return result


@case("graph: get_subgraphs returns compiled facades", "graph")
def get_subgraphs_case(engine):
    class State(TypedDict, total=False):
        value: int

    child_graph = engine.StateGraph(State)
    child_graph.add_node("inner", lambda state: {"value": 1})
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile()
    return [
        {
            "name": name,
            "type": type(subgraph).__name__,
            "nodes": sorted(str(node) for node in subgraph.get_graph().nodes),
        }
        for name, subgraph in app.get_subgraphs()
    ]


@case("graph: get_subgraphs namespace and recurse", "graph")
def get_subgraphs_options(engine):
    class State(TypedDict, total=False):
        value: int

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("inner", lambda state: {"value": 1})
    grandchild_graph.add_edge(engine.START, "inner")
    grandchild_graph.add_edge("inner", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("sub", grandchild)
    child_graph.add_edge(engine.START, "sub")
    child_graph.add_edge("sub", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile()

    options = (
        {},
        {"recurse": True},
        {"namespace": "child"},
        {"namespace": "child", "recurse": True},
        {"namespace": "child|sub"},
        {"namespace": "child|sub", "recurse": True},
    )
    return {
        str(option): [
            (name, type(subgraph).__name__)
            for name, subgraph in app.get_subgraphs(**option)
        ]
        for option in options
    }


@case("graph: compiled nodes and channels objects", "graph")
def compiled_nodes_channels(engine):
    class State(TypedDict, total=False):
        value: int

    graph = engine.StateGraph(State)
    graph.add_node("a", lambda state: {"value": 1})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()
    fields = (
        "bound",
        "channels",
        "triggers",
        "metadata",
        "retry_policy",
        "cache_policy",
        "is_error_handler",
    )
    return {
        "node_keys": list(app.nodes),
        "node_types": [type(node).__name__ for node in app.nodes.values()],
        "node_fields": [
            [field for field in fields if hasattr(node, field)]
            for node in app.nodes.values()
        ],
        "channel_keys": list(app.channels),
        "channel_types": [
            type(channel).__name__ for channel in app.channels.values()
        ],
    }


@case("graph: builder introspection structures", "graph")
def builder_introspection(engine):
    import dataclasses

    class State(TypedDict, total=False):
        value: int

    graph = engine.StateGraph(State)
    graph.add_node("a", lambda state: {"value": 1})
    graph.add_node("b", lambda state: {"value": 2})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", engine.END)
    graph.add_conditional_edges("a", lambda state: "b")
    before = bool(graph.compiled)
    app = graph.compile()
    del app

    def schema_name(schema):
        return getattr(schema, "__name__", str(schema))

    return {
        "nodes": {
            name: [field.name for field in dataclasses.fields(spec)]
            for name, spec in graph.nodes.items()
        },
        "edges": sorted([list(edge) for edge in graph.edges]),
        "branches": sorted(graph.branches),
        "channels": {
            name: type(channel).__name__
            for name, channel in graph.channels.items()
        },
        "schemas": [
            [schema_name(schema), sorted(channels)]
            for schema, channels in graph.schemas.items()
        ],
        "waiting_edges": sorted([list(edge) for edge in graph.waiting_edges]),
        "compiled_before": before,
        "compiled_after": bool(graph.compiled),
    }


@case("graph: compiled run signatures", "graph")
def compiled_run_signatures(engine):
    import inspect

    class State(TypedDict, total=False):
        value: int

    graph = engine.StateGraph(State)
    graph.add_node("n", lambda state: {"value": 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    return {
        method: str(inspect.signature(getattr(app, method)))
        for method in ("invoke", "ainvoke", "stream", "astream")
    }


@case("graph: compiled graph exposes its attributes", "graph")
def compiled_attributes(engine):
    class State(TypedDict, total=False):
        value: int

    graph = engine.StateGraph(State)
    graph.add_node("a", lambda state: {})
    graph.add_node("b", lambda state: {})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", engine.END)
    app = graph.compile()
    return {
        "stream_mode": app.stream_mode,
        "stream_eager": app.stream_eager,
        "config": app.config,
        "trigger_to_nodes": {
            key: list(value) for key, value in app.trigger_to_nodes.items()
        },
    }


@case("graph: schema introspection matches the declared state", "graph")
def schema_introspection(engine):
    graph = engine.StateGraph(SchemaState)
    graph.add_node("a", lambda state: {})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()

    class Input(TypedDict, total=False):
        q: int

    class Output(TypedDict, total=False):
        answer: int

    override = engine.StateGraph(
        SchemaState, input_schema=Input, output_schema=Output
    )
    override.add_node("a", lambda state: {})
    override.add_edge(engine.START, "a")
    override.add_edge("a", engine.END)
    override_app = override.compile()
    return {
        "input": app.get_input_jsonschema(),
        "output": app.get_output_jsonschema(),
        "config": app.get_config_jsonschema(),
        "input_model": app.get_input_schema().__name__,
        "output_model": app.get_output_schema().__name__,
        "input_model_schema": app.input_schema.model_json_schema(),
        "output_model_schema": app.output_schema.model_json_schema(),
        "override_input": override_app.get_input_jsonschema(),
        "override_output": override_app.get_output_jsonschema(),
    }


@case("graph: schema introspection for dataclass and dict states", "graph")
def schema_introspection_other(engine):
    @dataclasses.dataclass
    class DataState:
        value: int = 0

    def compile(schema):
        graph = engine.StateGraph(schema)
        graph.add_node("a", lambda state: {})
        graph.add_edge(engine.START, "a")
        graph.add_edge("a", engine.END)
        return graph.compile()

    dataclass_app = compile(DataState)
    dict_app = compile(dict)
    return {
        "dataclass": {
            "input": dataclass_app.get_input_jsonschema(),
            "output": dataclass_app.get_output_jsonschema(),
        },
        "dict": {
            "input": dict_app.get_input_jsonschema(),
            "output": dict_app.get_output_jsonschema(),
        },
    }


@case("data classes are not mutated by the run", "graph")
def dataclass_not_mutated(engine):
    import copy

    state = DCState(value=5)
    original = copy.deepcopy(state)
    graph = engine.StateGraph(DCState)
    graph.add_node("n", lambda s: {"value": s.value + 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    graph.compile().invoke(state)
    return {"equal": state == original, "value": observe.value(state.value)}

@case("compiled graph: attach_edge wires nodes after compile", "graph")
def attach_edge_after_compile(engine):
    class State(TypedDict, total=False):
        value: int

    def a(state):
        return {"value": state.get("value", 0) + 1}

    def b(state):
        return {"value": state["value"] + 10}

    graph = engine.StateGraph(State)
    graph.add_node("a", a)
    graph.add_node("b", b)
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()
    app.attach_edge("a", "b")
    app.attach_edge("b", engine.END)
    return {
        "invoke": observe.value(app.invoke({"value": 0})),
        "updates": observe.chunks(app.stream({"value": 0}, stream_mode="updates")),
    }
