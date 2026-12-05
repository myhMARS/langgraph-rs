"""``langgraph.prebuilt.chat_agent_executor`` equivalents.

Besides ``create_react_agent`` this module exposes LangGraph's agent state schemas so code that
passes ``state_schema=AgentState`` (or the structured-response variant) keeps working.
"""

from __future__ import annotations

from typing import Annotated, Any, TypedDict

from .._compat import module_getattr, re_export
from ..errors import ErrorCode, create_error_message
from ..graph.message import add_messages
from ..runtime import Runtime
from .tool_node import ToolCallWithContext
from ..managed import IsLastStep, RemainingSteps

try:  # LangChain message schema, when available
    from langchain_core.messages import AnyMessage
except Exception:  # pragma: no cover - langchain_core is optional
    AnyMessage = Any  # type: ignore[misc, assignment]

__all__ = [
    "AgentState",
    "AgentStatePydantic",
    "AgentStateWithStructuredResponse",
    "AgentStateWithStructuredResponsePydantic",
    "ErrorCode",
    "LanguageModelLike",
    "Runtime",
    "ToolCallWithContext",
    "create_error_message",
    "Prompt",
    "StateSchema",
    "StateSchemaType",
    "StructuredResponse",
    "create_react_agent",
    "create_tool_calling_executor",
]


class AgentState(TypedDict):
    """LangGraph's default agent state."""

    messages: Annotated[list[AnyMessage], add_messages]
    remaining_steps: RemainingSteps
    is_last_step: IsLastStep


class AgentStateWithStructuredResponse(TypedDict):
    """Agent state with the parsed `structured_response` channel."""

    messages: Annotated[list[AnyMessage], add_messages]
    remaining_steps: RemainingSteps
    is_last_step: IsLastStep
    structured_response: Any


class AgentStatePydantic:
    """Pydantic flavour of :class:`AgentState` (kept for annotations)."""

    def __init__(self, **values: Any) -> None:
        self.messages = values.get("messages", [])
        self.remaining_steps = values.get("remaining_steps")
        self.is_last_step = values.get("is_last_step")


class AgentStateWithStructuredResponsePydantic(AgentStatePydantic):
    """Pydantic flavour of :class:`AgentStateWithStructuredResponse`."""

    def __init__(self, **values: Any) -> None:
        super().__init__(**values)
        self.structured_response = values.get("structured_response")


try:  # pragma: no cover - pydantic is normally available through langchain_core
    from pydantic import BaseModel as _BaseModel
except Exception:  # pragma: no cover
    _BaseModel = object  # type: ignore[misc, assignment]

#: LangGraph's structured-response type (`dict` or a pydantic model).
StructuredResponse = dict | _BaseModel

#: Accepted `prompt` / `model` shapes (kept as aliases for annotations).
Prompt = Any
LanguageModelLike = Any
StateSchema = Any
StateSchemaType = Any

_MISSING = re_export(globals(), ["create_react_agent"])
#: The native builder; the public name wraps its result in the `Runnable` facade.
_native_create_react_agent = globals()["create_react_agent"]


def _coerce_agent_messages(value: Any) -> Any:
    """Turn message-like entries of the `messages` channel into LangChain message objects.

    The native agent writes JSON tool messages and accepts tuple/dict inputs; LangGraph's
    `create_react_agent` graph stores real `BaseMessage` objects on both sides.
    """
    if not isinstance(value, dict) or "messages" not in value:
        return value
    messages = value.get("messages")
    if not isinstance(messages, (list, tuple)) or not messages:
        return value
    try:
        from langchain_core.messages import BaseMessage, convert_to_messages
    except Exception:  # pragma: no cover - langchain-core is required at import time
        return value
    if all(isinstance(message, BaseMessage) for message in messages):
        return value
    try:
        converted = convert_to_messages(list(messages))
    except Exception:
        return value
    return {**value, "messages": converted}


def _coerce_agent_chunk(chunk: Any) -> Any:
    """Coerce message lists inside stream chunks (values/updates/v2 parts and tuples)."""
    if isinstance(chunk, tuple) and len(chunk) == 2:
        mode, payload = chunk
        return (mode, _coerce_agent_chunk(payload))
    if isinstance(chunk, dict):
        if "messages" in chunk:
            return _coerce_agent_messages(chunk)
        if "data" in chunk and isinstance(chunk["data"], dict):
            return {**chunk, "data": _coerce_agent_chunk(chunk["data"])}
        return {key: _coerce_agent_chunk(value) for key, value in chunk.items()}
    return chunk


def create_react_agent(
    model: Any,
    tools: Any,
    *,
    prompt: Any = None,
    response_format: Any = None,
    pre_model_hook: Any = None,
    post_model_hook: Any = None,
    state_schema: Any = None,
    context_schema: Any = None,
    config_schema: Any = None,
    checkpointer: Any = None,
    store: Any = None,
    interrupt_before: Any = None,
    interrupt_after: Any = None,
    debug: bool = False,
    version: str = "v2",
    name: str | None = None,
    deprecated_kwargs: Any = None,
    **kwargs: Any,
) -> Any:
    """LangGraph's deprecated agent helper, built by the native engine."""
    from ..graph._schema import normalize_schema
    from ..graph.state import CompiledStateGraph

    class _ReactAgentGraph(CompiledStateGraph):
        """Compiled graph with LangGraph's message coercion on the boundary."""

        def invoke(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
            return _coerce_agent_messages(
                super().invoke(_coerce_agent_messages(input), config, **kwargs)
            )

        async def ainvoke(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
            return _coerce_agent_messages(
                await super().ainvoke(_coerce_agent_messages(input), config, **kwargs)
            )

        def stream(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
            for chunk in super().stream(
                _coerce_agent_messages(input), config, **kwargs
            ):
                yield _coerce_agent_chunk(chunk)

        async def astream(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
            async for chunk in super().astream(
                _coerce_agent_messages(input), config, **kwargs
            ):
                yield _coerce_agent_chunk(chunk)

    # The extension only accepts a normalised schema dict; class schemas are expanded here.
    if state_schema is not None:
        state_schema = normalize_schema(state_schema)
    return _ReactAgentGraph(
        _native_create_react_agent(
            model,
            tools,
            prompt=prompt,
            response_format=response_format,
            state_schema=state_schema,
            # LangGraph's deprecated helper calls this `config_schema`; the native engine models it
            # as the run's context schema. An explicit `context_schema` wins.
            context_schema=context_schema
            if context_schema is not None
            else kwargs.pop("context_schema", config_schema),
            pre_model_hook=pre_model_hook,
            post_model_hook=post_model_hook,
            checkpointer=checkpointer,
            store=store,
            interrupt_before=interrupt_before,
            interrupt_after=interrupt_after,
            debug=debug,
            version=version,
            name=name,
            **kwargs,
        )
    )


#: Deprecated LangGraph name for `create_react_agent`.
create_tool_calling_executor = create_react_agent
__getattr__ = module_getattr(__name__, globals(), _MISSING)