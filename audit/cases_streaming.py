"""Streaming parity cases: modes, versions, subgraphs and async delivery."""
from __future__ import annotations

import asyncio
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class StreamState(TypedDict, total=False):
    value: int
    log: Annotated[list, lambda left, right: left + right]


def _cfg(tag):
    return {"configurable": {"thread_id": tag}}


def _basic(engine, *, saver=True, nodes=None):
    graph = engine.StateGraph(StreamState)
    nodes = nodes or [
        ("a", lambda state: {"value": 1, "log": ["a"]}),
        ("b", lambda state: {"value": state["value"] + 1, "log": ["b"]}),
    ]
    for name, fn in nodes:
        graph.add_node(name, fn)
    graph.add_edge(engine.START, nodes[0][0])
    for (left, _), (right, _) in zip(nodes, nodes[1:]):
        graph.add_edge(left, right)
    graph.add_edge(nodes[-1][0], engine.END)
    return graph.compile(checkpointer=engine.InMemorySaver() if saver else None)


@case("stream: values mode", "streaming")
def values_mode(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(app.stream({"value": 0, "log": []}, stream_mode="values"))


@case("stream: updates mode", "streaming")
def updates_mode(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(app.stream({"value": 0, "log": []}, stream_mode="updates"))


@case("stream: the default mode", "streaming")
def default_mode(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(app.stream({"value": 0, "log": []}))


@case("stream: several modes in one call", "streaming")
def multi_mode(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(
        app.stream({"value": 0, "log": []}, stream_mode=["values", "updates"])
    )


@case("stream: a one-element mode list keeps the tuple wrapper", "streaming")
def single_mode_list(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(app.stream({"value": 0, "log": []}, stream_mode=["values"]))


@case("stream: custom mode", "streaming")
def custom_mode(engine):
    def node(state):
        engine.get_stream_writer()({"progress": "a"})
        return {"value": 1}

    graph = engine.StateGraph(StreamState)
    graph.add_node("a", node)
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()
    return observe.chunks(app.stream({}, stream_mode="custom"))


@case("stream: custom + values together", "streaming")
def custom_multi(engine):
    def node(state):
        engine.get_stream_writer()({"progress": "a"})
        return {"value": 1}

    graph = engine.StateGraph(StreamState)
    graph.add_node("a", node)
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()
    return observe.chunks(
        app.stream({}, stream_mode=["custom", "values"])
    )


@case("stream: v2 stream parts", "streaming")
def v2_parts(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(
        app.stream({"value": 0, "log": []}, stream_mode="values", version="v2")
    )


@case("stream: v2 parts from multiple modes", "streaming")
def v2_multi(engine):
    app = _basic(engine, saver=False)
    return observe.chunks(
        app.stream(
            {"value": 0, "log": []}, stream_mode=["updates", "values"], version="v2"
        )
    )


@case("stream: messages mode forwards a node message", "streaming")
def stream_messages(engine):
    from typing import Annotated

    from langchain_core.messages import AIMessage

    class State(TypedDict, total=False):
        messages: list

    State.__annotations__["messages"] = Annotated[list, engine.add_messages]

    def node(state):
        return {"messages": [AIMessage(content="hi")]}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()
    chunks = []
    for message, metadata in app.stream({"messages": []}, stream_mode="messages"):
        cleaned = {
            key: list(value) if isinstance(value, tuple) else value
            for key, value in metadata.items()
        }
        namespace = cleaned.get("langgraph_checkpoint_ns")
        if isinstance(namespace, str):
            cleaned["langgraph_checkpoint_ns"] = namespace.split(":", 1)[0]
        chunks.append(
            {
                "type": type(message).__name__,
                "content": getattr(message, "content", None),
                "metadata": cleaned,
            }
        )
    return chunks


@case("stream: messages metadata inside a subgraph", "streaming")
def stream_messages_subgraph(engine):
    from langchain_core.messages import AIMessage

    class State(TypedDict, total=False):
        messages: list

    State.__annotations__["messages"] = Annotated[list, engine.add_messages]

    def node(state):
        return {"messages": [AIMessage(content="hi")]}

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("deep", node)
    grandchild_graph.add_edge(engine.START, "deep")
    grandchild_graph.add_edge("deep", engine.END)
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

    def clean_namespace(value):
        return "|".join(part.split(":", 1)[0] for part in value.split("|"))

    chunks = []
    for namespace, (message, metadata) in app.stream(
        {"messages": []}, stream_mode="messages", subgraphs=True
    ):
        cleaned = {}
        for key, value in metadata.items():
            if key in ("langgraph_checkpoint_ns", "checkpoint_ns"):
                cleaned[key] = clean_namespace(value)
            elif isinstance(value, tuple):
                cleaned[key] = list(value)
            else:
                cleaned[key] = value
        chunks.append(
            {
                "namespace": [part.split(":", 1)[0] for part in namespace],
                "type": type(message).__name__,
                "content": message.content,
                "metadata": cleaned,
            }
        )
    return chunks


@case("stream: messages in a multi-mode stream", "streaming")
def stream_messages_multi(engine):
    from langchain_core.messages import AIMessage

    class State(TypedDict, total=False):
        messages: list

    State.__annotations__["messages"] = Annotated[list, engine.add_messages]

    def node(state):
        return {"messages": [AIMessage(content="hi")]}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()

    chunks = []
    for mode, payload in app.stream(
        {"messages": []}, stream_mode=["messages", "updates"]
    ):
        if mode == "messages":
            message, metadata = payload
            chunks.append(
                {
                    "mode": mode,
                    "type": type(message).__name__,
                    "content": message.content,
                    "node": metadata.get("langgraph_node"),
                    "step": metadata.get("langgraph_step"),
                }
            )
        else:
            chunks.append({"mode": mode, "payload": observe.value(payload)})
    return chunks


@case("stream: astream_events v3 without live delivery", "streaming")
def events_v3_without_live(engine):
    class State(TypedDict, total=False):
        x: int

    graph = engine.StateGraph(State)
    graph.add_node("n", lambda state: {"x": 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()

    async def scenario():
        run = await app.astream_events({"x": 0}, version="v3", live=False)
        events = []
        async for event in run:
            events.append(
                {
                    "method": event["method"],
                    "data": observe.value(event["params"]["data"]),
                    "namespace": list(event["params"]["namespace"]),
                    "interrupts": len(event["params"]["interrupts"]),
                }
            )
        return events

    return asyncio.run(scenario())


@case("stream: debug and tasks are interleaved per superstep", "streaming")
def debug_and_tasks_order(engine):
    class State(TypedDict, total=False):
        value: int

    def a(state):
        return {"value": 1}

    def b(state):
        return {"value": 2}

    graph = engine.StateGraph(State)
    graph.add_node("a", a)
    graph.add_node("b", b)
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", engine.END)
    app = graph.compile()
    return observe.chunks(list(app.stream({}, stream_mode=["debug", "tasks"])))


@case("stream: tasks mode", "streaming")
def tasks_mode(engine):
    app = _basic(engine, saver=False)
    chunks = list(app.stream({"value": 0, "log": []}, stream_mode="tasks"))
    view = []
    for chunk in chunks:
        if isinstance(chunk, dict):
            view.append({key: observe.value(chunk[key]) for key in sorted(chunk)})
        else:
            view.append(observe.value(chunk))
    return view


@case("stream: checkpoints mode", "streaming")
def checkpoints_mode(engine):
    app = _basic(engine)
    return observe.chunks(
        app.stream({"value": 0, "log": []}, _cfg("stream-checkpoints"), stream_mode="checkpoints")
    )


@case("stream: a pause is reported and can be resumed", "streaming")
def stream_interrupt(engine):
    def node(state):
        answer = engine.interrupt({"question": "name"})
        return {"value": len(str(answer))}

    graph = engine.StateGraph(StreamState)
    graph.add_node("ask", node)
    graph.add_edge(engine.START, "ask")
    graph.add_edge("ask", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("stream-interrupt")
    paused = observe.chunks(app.stream({}, cfg, stream_mode="values"))
    resumed = observe.chunks(
        app.stream(engine.Command(resume="abc"), cfg, stream_mode="values")
    )
    return {"paused": paused, "resumed": resumed}


@case("stream: subgraphs=True forwards child chunks with a namespace", "streaming")
def subgraph_stream(engine):
    child = engine.StateGraph(StreamState)
    child.add_node("inner", lambda state: {"value": state["value"] + 10})
    child.add_edge(engine.START, "inner")
    child.add_edge("inner", engine.END)
    parent = engine.StateGraph(StreamState)
    parent.add_node("child", child.compile())
    parent.add_node("outer", lambda state: {"log": ["outer"]})
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", "outer")
    parent.add_edge("outer", engine.END)
    app = parent.compile()
    return observe.chunks(
        app.stream({"value": 0}, stream_mode="values", subgraphs=True)
    )


@case("stream: a fresh empty input has no starting values chunk", "streaming")
def empty_input_no_initial_chunk(engine):
    graph = engine.StateGraph(StreamState)
    graph.add_node("a", lambda state: {"value": 1})
    graph.add_edge(engine.START, "a")
    graph.add_edge("a", engine.END)
    app = graph.compile()
    empty = observe.chunks(app.stream({}, stream_mode="values"))
    with_input = observe.chunks(app.stream({"value": 0}, stream_mode="values"))
    return {"empty": empty, "with_input": with_input}


@case("stream: debug mode chunk shapes", "streaming")
def debug_mode(engine):
    app = _basic(engine, saver=False)
    view = []
    for chunk in app.stream({"value": 0, "log": []}, stream_mode="debug"):
        if isinstance(chunk, dict):
            payload = chunk.get("payload")
            view.append(
                {
                    "type": chunk.get("type"),
                    "step": chunk.get("step"),
                    "payload_keys": sorted(payload) if isinstance(payload, dict) else observe.value(payload),
                }
            )
        else:
            view.append(observe.value(chunk))
    return view


@case("stream: async astream yields the same chunks", "streaming")
def astream_values(engine):
    app = _basic(engine, saver=False)

    async def collect():
        return [chunk async for chunk in app.astream({"value": 0, "log": []}, stream_mode="values")]

    return observe.chunks(asyncio.run(collect()))


@case("stream: async astream with updates", "streaming")
def astream_updates(engine):
    app = _basic(engine, saver=False)

    async def collect():
        return [chunk async for chunk in app.astream({"value": 0}, stream_mode="updates")]

    return observe.chunks(asyncio.run(collect()))