"""Prebuilt `ToolNode` / `tools_condition` parity cases."""
from __future__ import annotations

from typing import Annotated, Sequence

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool

from audit import observe
from audit.harness import case


@tool
def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b


@tool
def boom(reason: str) -> str:
    """Always fails."""
    raise ValueError(reason)


def _ai(*calls):
    return AIMessage(
        content="",
        tool_calls=[
            {"name": name, "args": args, "id": call_id, "type": "tool_call"}
            for call_id, name, args in calls
        ],
    )


def _msg(message):
    if isinstance(message, dict):
        message_id = message.get("id")
        if isinstance(message_id, str) and message_id.startswith("lc_run--"):
            message_id = "lc_run-id"
        return {
            "type": message.get("type") or message.get("role"),
            "content": observe.value(message.get("content")),
            "name": message.get("name"),
            "tool_call_id": message.get("tool_call_id"),
            "status": message.get("status"),
            "id": observe.shape(message_id) if message_id else None,
        }
    message_id = getattr(message, "id", None)
    if isinstance(message_id, str) and message_id.startswith("lc_run--"):
        message_id = "lc_run-id"
    return {
        "type": message.type,
        "content": observe.value(message.content),
        "name": getattr(message, "name", None),
        "tool_call_id": getattr(message, "tool_call_id", None),
        "status": getattr(message, "status", None),
        "id": observe.shape(message_id) if message_id else None,
    }


def _run(engine, node, state):
    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", node)
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    return graph.compile().invoke(state)


def _message_result(engine, node, state):
    output = _run(engine, node, state)
    return [_msg(message) for message in output["messages"]]


@case("tool node: node-level store overrides the run store", "prebuilt")
def tool_node_store(engine):
    from typing import Annotated

    from langchain_core.messages import AIMessage
    from langchain_core.tools import tool

    @tool
    def remember(value: str, store: Annotated[object, engine.InjectedStore]) -> str:
        """Remember a value in the injected store."""
        store.put(("mem",), "k", {"value": value})
        return "stored"

    node_store = engine.InMemoryStore()
    run_store = engine.InMemoryStore()
    graph = engine.StateGraph({"messages": "messages"})
    graph.add_node("tools", engine.ToolNode([remember], store=node_store))
    graph.add_edge(engine.START, "tools")
    graph.add_edge("tools", engine.END)
    app = graph.compile(store=run_store)
    message = AIMessage(
        content="",
        tool_calls=[{"name": "remember", "args": {"value": "v"}, "id": "c1"}],
    )
    app.invoke({"messages": [message]})
    node_item = node_store.get(("mem",), "k")
    run_item = run_store.get(("mem",), "k")
    return {
        "node_store": None if node_item is None else node_item.value,
        "run_store": None if run_item is None else run_item.value,
    }


@case("tool node: invokes one tool", "prebuilt")
def tool_node_single(engine):
    node = engine.ToolNode([add])
    state = {"messages": [_ai(("call_1", "add", {"a": 1, "b": 2}))]}
    return _message_result(engine, node, state)


@case("tool node: parallel tool calls", "prebuilt")
def tool_node_parallel(engine):
    node = engine.ToolNode([add])
    state = {
        "messages": [
            _ai(("call_1", "add", {"a": 1, "b": 2}), ("call_2", "add", {"a": 3, "b": 4}))
        ]
    }
    return _message_result(engine, node, state)


@case("tool node: tool errors become messages", "prebuilt")
def tool_node_error(engine):
    node = engine.ToolNode([boom])
    state = {"messages": [_ai(("call_1", "boom", {"reason": "nope"}))]}
    return _message_result(engine, node, state)


@case("tool node: invalid arguments become messages", "prebuilt")
def tool_node_invalid_args(engine):
    node = engine.ToolNode([add])
    state = {"messages": [_ai(("call_1", "add", {"a": "x", "b": 2}))]}
    try:
        return _message_result(engine, node, state)
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"


@case("tool node: handle_tool_errors=False raises", "prebuilt")
def tool_node_raise(engine):
    node = engine.ToolNode([boom], handle_tool_errors=False)
    state = {"messages": [_ai(("call_1", "boom", {"reason": "nope"}))]}
    try:
        _run(engine, node, state)
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"
    return None


@case("tool node: an unknown tool name", "prebuilt")
def tool_node_unknown(engine):
    node = engine.ToolNode([add])
    state = {"messages": [_ai(("call_1", "missing", {}))]}
    try:
        return _message_result(engine, node, state)
    except Exception as error:  # noqa: BLE001
        return f"{type(error).__name__}: {error}"


class _FakeToolModel(BaseChatModel):
    """One tool call on the first turn, then a final answer."""

    calls: int = 0

    def bind_tools(self, tools, **kwargs):
        return self

    def _llm_type(self) -> str:
        return "fake-tool-model"

    def _generate(
        self,
        messages: Sequence[BaseMessage],
        stop=None,
        run_manager=None,
        **kwargs,
    ) -> ChatResult:
        self.calls += 1
        if self.calls == 1:
            message = AIMessage(
                content="",
                tool_calls=[{"name": "add", "args": {"a": 1, "b": 2}, "id": "call_1"}],
            )
        else:
            message = AIMessage(content="done")
        return ChatResult(generations=[ChatGeneration(message=message)])


@case("prebuilt: ToolNode injects ToolRuntime.context", "prebuilt")
def tool_runtime_context(engine):
    def who(runtime):
        """Return the runtime context."""
        return str(runtime.context)

    # The module uses postponed annotations, so attach the engine's class explicitly.
    who.__annotations__ = {"runtime": engine.ToolRuntime, "return": str}
    who_tool = tool(who)

    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", engine.ToolNode([who_tool]))
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    result = graph.compile().invoke(
        {"messages": [_ai(("call-1", "who", {}))]}, context={"user": "ada"}
    )
    return [_msg(message) for message in result["messages"]]


@case("prebuilt: ToolRuntime exposes the run context", "prebuilt")
def tool_runtime_fields(engine):
    captured = {}

    def info(runtime):
        """Describe the runtime."""
        message = runtime.state["messages"][0]
        captured.update(
            {
                "state_message_type": type(message).__name__,
                "state_message_content": message.content,
                "context": runtime.context,
                "thread_id": runtime.config.get("configurable", {}).get("thread_id"),
                "tool_call_id": runtime.tool_call_id,
                "has_store": runtime.store is not None,
                "has_writer": callable(runtime.stream_writer),
                "tools": sorted(getattr(item, "name", str(item)) for item in runtime.tools),
                "attempt": runtime.execution_info.node_attempt,
                "ns_present": bool(runtime.execution_info.checkpoint_ns),
            }
        )
        return "ok"

    info.__annotations__ = {"runtime": engine.ToolRuntime, "return": str}
    info_tool = tool(info)

    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", engine.ToolNode([info_tool]))
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    app = graph.compile(
        checkpointer=engine.InMemorySaver(), store=engine.InMemoryStore()
    )
    cfg = {"configurable": {"thread_id": "tool-runtime-fields"}}
    result = app.invoke(
        {"messages": [_ai(("call-1", "info", {}))]},
        cfg,
        context={"user": "ada"},
    )
    last = result["messages"][-1]
    captured["result"] = last["content"] if isinstance(last, dict) else last.content
    return captured


@case("prebuilt: InjectedState receives message objects", "prebuilt")
def injected_state_messages(engine):
    def read(state):
        """Report the message type."""
        return type(state["messages"][0]).__name__

    read.__annotations__ = {
        "state": Annotated[dict, engine.InjectedState],
        "return": str,
    }
    read_tool = tool(read)

    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", engine.ToolNode([read_tool]))
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    result = graph.compile().invoke(
        {"messages": [_ai(("call-1", "read", {}))]}
    )
    return [_msg(message) for message in result["messages"]]


@case("prebuilt: ToolRuntime.stream_writer emits custom chunks", "prebuilt")
def tool_stream_writer(engine):
    def tick(runtime):
        """Emit one chunk."""
        runtime.stream_writer({"tick": 1})
        return "ok"

    tick.__annotations__ = {"runtime": engine.ToolRuntime, "return": str}
    tick_tool = tool(tick)

    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", engine.ToolNode([tick_tool]))
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    app = graph.compile()
    chunks = [
        chunk
        for chunk in app.stream(
            {"messages": [_ai(("call-1", "tick", {}))]}, stream_mode="custom"
        )
    ]
    return {"chunks": observe.value(chunks)}


@case("prebuilt: InjectedStore receives the run store", "prebuilt")
def injected_store(engine):
    def remember(value, store):
        """Store a value and read it back."""
        store.put(("mem",), "k", {"v": value})
        return store.get(("mem",), "k").value["v"]

    remember.__annotations__ = {
        "value": str,
        "store": Annotated[engine.BaseStore, engine.InjectedStore],
        "return": str,
    }
    remember_tool = tool(remember)

    graph = engine.StateGraph(engine.MessagesState)
    graph.add_node("tools", engine.ToolNode([remember_tool]))
    graph.set_entry_point("tools")
    graph.set_finish_point("tools")
    result = graph.compile(store=engine.InMemoryStore()).invoke(
        {"messages": [_ai(("call-1", "remember", {"value": "ada"}))]}
    )
    return [_msg(message) for message in result["messages"]]


@case("prebuilt: create_react_agent runs the tool loop", "prebuilt")
def react_agent_loop(engine):
    app = engine.create_react_agent(_FakeToolModel(), [add])
    output = app.invoke({"messages": [("user", "hi")]})
    return [_msg(message) for message in output["messages"]]


@case("prebuilt: create_react_agent streams message objects", "prebuilt")
def react_agent_stream(engine):
    app = engine.create_react_agent(_FakeToolModel(), [add])
    chunks = list(
        app.stream({"messages": [("user", "hi")]}, stream_mode="values")
    )
    return [_msg(message) for message in chunks[-1]["messages"]]


@case("prebuilt: tools_condition routes", "prebuilt")
def tools_condition_routes(engine):
    with_calls = {"messages": [_ai(("call_1", "add", {"a": 1, "b": 2}))]}
    without_calls = {"messages": [AIMessage(content="done")]}
    return {
        "with_calls": observe.value(engine.tools_condition(with_calls)),
        "without_calls": observe.value(engine.tools_condition(without_calls)),
    }