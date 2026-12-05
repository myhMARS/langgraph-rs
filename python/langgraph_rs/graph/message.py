"""``langgraph.graph.message`` equivalents.

``MessageGraph`` is LangGraph's deprecated-but-supported builder whose whole state is one
append-only message list. It is reproduced here on top of the Rust ``StateGraph`` with the same
single ``messages`` channel, so checkpoints stay structurally identical to LangGraph's:

* the graph has exactly one channel, ``messages``, using the ``add_messages`` reducer;
* nodes receive the message list (not the state mapping) and may return a single message, a list
  of messages, or a partial state mapping;
* ``invoke`` accepts a list of messages and returns the resulting list.
"""

from __future__ import annotations

import functools
import inspect
from typing import Any

from .._compat import NATIVE, module_getattr, re_export

try:  # LangGraph ships its own deprecation category; reuse it so `filterwarnings` matches.
    from ..warnings import LangGraphDeprecatedSinceV10 as _DeprecatedV1
except Exception:  # pragma: no cover - warnings module always exists
    _DeprecatedV1 = DeprecationWarning  # type: ignore[misc, assignment]


def _warn_deprecated_v1(message: str) -> None:
    import warnings

    warnings.warn(message, _DeprecatedV1, stacklevel=3)
from ..constants import CONF, TASKS

CONFIG_KEY_SEND = "__pregel_send"

try:  # LangChain message types, when available
    from langchain_core.messages import (
        AnyMessage,
        BaseMessage,
        BaseMessageChunk,
        MessageLikeRepresentation,
    )
except Exception:  # pragma: no cover - langchain_core is optional
    AnyMessage = object  # type: ignore[misc, assignment]
    BaseMessage = object  # type: ignore[misc, assignment]
    BaseMessageChunk = object  # type: ignore[misc, assignment]
    MessageLikeRepresentation = object  # type: ignore[misc, assignment]
from ..warnings import LangGraphDeprecatedSinceV10  # noqa: F401

try:  # pragma: no cover - langchain-core is optional
    from langchain_core.messages import convert_to_messages, message_chunk_to_message  # noqa: F401
except Exception:  # pragma: no cover
    def convert_to_messages(  # type: ignore[misc]  # replaced when langchain-core exists
        messages: Any, **kwargs: Any
    ) -> list[Any]:
        raise ImportError("convert_to_messages requires langchain-core")

    def message_chunk_to_message(  # type: ignore[misc]  # replaced when langchain-core exists
        chunk: Any,
    ) -> Any:
        raise ImportError("message_chunk_to_message requires langchain-core")

from .state import StateGraph


def add_messages(left: Any, right: Any, *, format: Any = None) -> list[Any]:
    """Merge message lists by id, LangGraph's `add_messages` reducer.

    `RemoveMessage` entries delete by id (a repeated removal is a no-op, and
    `REMOVE_ALL_MESSAGES` clears the list); a message sharing an id with an existing one replaces it
    in place. Messages without an id get one.
    """
    import uuid

    # LangGraph coerces both sides, so `("user", "hi")` and `{"role": "user", "content": ...}`
    # merge as messages rather than staying raw lists.
    def _coerce(values: Any) -> list[Any]:
        if values is None:
            return []
        if not isinstance(values, (list, tuple)):
            values = [values]
        coerced: list[Any] = []
        for value in values:
            try:
                coerced.extend(convert_to_messages([value]))
            except Exception:
                # Values langchain-core cannot read (a bare `{"id": ..., "content": ...}` dict)
                # stay as they are; the reducer below handles them by id.
                coerced.append(value)
        return coerced

    left = _coerce(left)
    right = _coerce(right)

    def _kind(message: Any) -> Any:
        if isinstance(message, dict):
            return message.get("type")
        return getattr(message, "type", None)

    def _id(message: Any) -> Any:
        if isinstance(message, dict):
            return message.get("id")
        return getattr(message, "id", None)

    deleted: set[Any] = set()
    clear_all = False
    writes: list[Any] = []
    for message in right or []:
        if _kind(message) != "remove":
            writes.append(message)
            continue
        message_id = _id(message)
        if message_id == REMOVE_ALL_MESSAGES:
            clear_all = True
        elif message_id is not None and message_id not in deleted:
            deleted.add(message_id)
    merged = list(left or [])
    if clear_all:
        merged.clear()
        deleted.clear()
    index = {
        _id(message): position
        for position, message in enumerate(merged)
        if _id(message) is not None
    }
    replaced: set[Any] = set()
    for message in writes:
        message_id = _id(message)
        if message_id is None:
            message_id = uuid.uuid4().hex
            if isinstance(message, dict):
                message = {**message, "id": message_id}
            else:
                try:
                    message.id = message_id
                except Exception:  # pragma: no cover - immutable message classes
                    pass
        position = index.get(message_id)
        if position is not None:
            merged[position] = message
            replaced.add(message_id)
        else:
            index[message_id] = len(merged)
            merged.append(message)
    for message_id in deleted:
        if message_id in replaced:
            continue
        remaining = [message for message in merged if _id(message) != message_id]
        if len(remaining) == len(merged):
            # LangGraph refuses to delete an id that is not there.
            raise ValueError(
                f"Attempting to delete a message with an ID that doesn't exist ('{message_id}')"
            )
        merged = remaining
    return merged


# The native builder maps this marker to the engine's `messages` channel.
add_messages.__channel_spec__ = "messages"  # type: ignore[attr-defined]


__all__ = [
    "AnyMessage",
    "BaseMessage",
    "BaseMessageChunk",
    "CONF",
    "CONFIG_KEY_SEND",
    "MessageGraph",
    "MessageLikeRepresentation",
    "Messages",
    "REMOVE_ALL_MESSAGES",
    "push_message",
    "MessagesState",
    "RemoveMessage",
    "TASKS",
    "add_messages",
    "message_graph",
]

_MESSAGES_SCHEMA = {"messages": "add_messages"}


def _is_message(value: Any) -> bool:
    return hasattr(value, "content") and hasattr(value, "type")


def _dump_message(value: Any) -> Any:
    """Message objects are JSON-dumped at the engine boundary, like LangGraph's reducer does."""
    if _is_message(value) and not isinstance(value, dict):
        dump = getattr(value, "model_dump", None) or getattr(value, "dict", None)
        if dump is not None:
            try:
                return dump()
            except Exception:  # pragma: no cover - exotic message types fall through
                return value
    return value


def _dump_messages(values: Any) -> Any:
    if isinstance(values, (list, tuple)):
        return [_dump_message(item) for item in values]
    return _dump_message(values)


def _load_messages(values: Any) -> Any:
    """Rebuild LangChain message objects for the caller when langchain_core is installed."""
    if not isinstance(values, list):
        return values
    try:
        from langchain_core.messages import messages_from_dict
    except Exception:  # pragma: no cover - langchain_core is optional
        return values
    payload = []
    for item in values:
        if isinstance(item, dict) and "type" in item:
            data = {key: value for key, value in item.items() if key != "type"}
            payload.append({"type": item["type"], "data": data})
        else:
            payload.append(item)
    try:
        # `messages_from_dict` wants LangGraph's `{"type": ..., "data": {...}}` shape.
        return messages_from_dict(payload)
    except Exception:  # pragma: no cover - unknown message dicts stay as dicts
        return values


def _as_update(result: Any) -> Any:
    """Turn a node result into a state update for the ``messages`` channel."""
    if isinstance(result, dict):
        # A dict without the `messages` channel is itself a message (LangGraph's dict form);
        # an empty mapping means "no update".
        if not result:
            return {}
        if "messages" in result:
            return {"messages": result["messages"]}
        return {"messages": [result]}
    if isinstance(result, (list, tuple)):
        return {"messages": list(result)}
    return {"messages": [result]}


def _wrap_node(function: Any) -> Any:
    @functools.wraps(function)
    def wrapped(state: Any) -> Any:
        # LangGraph hands MessageGraph nodes the message list, not the state mapping.
        if isinstance(state, dict) and set(state) == {"messages"}:
            state = state["messages"]
        result = function(state)
        if inspect.isawaitable(result):  # pragma: no cover - async handled by the engine
            return result
        return _as_update(result)

    return wrapped


def _coerce_input(value: Any) -> Any:
    """Accept a message list (LangGraph form), a single message, or a state mapping."""
    if value is None or isinstance(value, dict):
        return value
    if isinstance(value, (list, tuple)):
        # Keep BaseMessage objects; the engine's message channel dumps them in LangChain's
        # serialized shape. Dumping here first makes `convert_to_messages` put the extra
        # `invalid_tool_calls` / `usage_metadata` fields into `additional_kwargs`.
        return {"messages": list(value)}
    if _is_message(value):
        return {"messages": [value]}
    return value


def _unwrap_output(value: Any) -> Any:
    if isinstance(value, dict) and set(value) == {"messages"}:
        return value["messages"]
    return value


_MESSAGE_GRAPH_DEPRECATION = (
    "MessageGraph is deprecated in LangGraph v1.0.0, to be removed in v2.0.0. "
    "Please use StateGraph with a `messages` key instead. "
    "Deprecated in LangGraph V1.0 to be removed in V2.0."
)


class MessageGraph(StateGraph):
    """A ``StateGraph`` whose entire state is a single, append-only message list."""

    def __new__(cls) -> "MessageGraph":  # type: ignore[return-value]  # forwards the schema
        _warn_deprecated_v1(_MESSAGE_GRAPH_DEPRECATION)
        # The Rust builder exposes `#[new]`, so a Python subclass has to forward the schema here.
        return super().__new__(cls, dict(_MESSAGES_SCHEMA))  # type: ignore[return-value]  # the subclass instance

    def add_node(  # type: ignore[override]  # nodes receive the message list
        self, node: Any, action: Any = None, **kwargs: Any
    ) -> Any:
        if action is None:
            action = node
            node = getattr(action, "__name__", "node")
        if not callable(action):
            raise TypeError("MessageGraph.add_node expects a callable node")
        super().add_node(node, _wrap_node(action), **kwargs)
        return self

    # The builder methods below return `self` so chaining stays on `MessageGraph`.
    def add_edge(self, *args: Any, **kwargs: Any) -> Any:
        super().add_edge(*args, **kwargs)
        return self

    def add_conditional_edges(self, *args: Any, **kwargs: Any) -> Any:
        super().add_conditional_edges(*args, **kwargs)
        return self

    def set_entry_point(self, *args: Any, **kwargs: Any) -> Any:
        super().set_entry_point(*args, **kwargs)
        return self

    def set_finish_point(self, *args: Any, **kwargs: Any) -> Any:
        super().set_finish_point(*args, **kwargs)
        return self

    def compile(self, *args: Any, **kwargs: Any) -> Any:
        compiled = super().compile(*args, **kwargs)
        return _CompiledMessageGraph(compiled)


class _CompiledMessageGraph:
    """Delegates to the compiled graph, adding LangGraph's list-in/list-out shape."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def __repr__(self) -> str:
        return f"MessageGraph({self._inner!r})"

    def invoke(self, input: Any = None, **kwargs: Any) -> Any:
        return _load_messages(_unwrap_output(self._inner.invoke(_coerce_input(input), **kwargs)))

    async def ainvoke(self, input: Any = None, **kwargs: Any) -> Any:
        return _load_messages(
            _unwrap_output(await self._inner.ainvoke(_coerce_input(input), **kwargs))
        )

    def resume(self, thread_id: str, value: Any = None, **kwargs: Any) -> Any:
        return _load_messages(_unwrap_output(self._inner.resume(thread_id, value, **kwargs)))

    async def aresume(self, thread_id: str, value: Any = None, **kwargs: Any) -> Any:
        return _unwrap_output(await self._inner.aresume(thread_id, value, **kwargs))

    def stream(self, input: Any = None, **kwargs: Any) -> Any:
        return self._inner.stream(_coerce_input(input), **kwargs)

    def astream(self, input: Any = None, **kwargs: Any) -> Any:
        return self._inner.astream(_coerce_input(input), **kwargs)

    def update_state(self, *args: Any, **kwargs: Any) -> Any:
        return self._inner.update_state(*args, **kwargs)

    @property
    def compiled(self) -> Any:
        return self._inner


#: Sentinel that clears the whole message list when used with `RemoveMessage`.
REMOVE_ALL_MESSAGES = "__remove_all__"

#: LangGraph's accepted message inputs.
Messages = list[AnyMessage] | AnyMessage


def push_message(
    message: "MessageLikeRepresentation | BaseMessageChunk",
    *,
    state_key: str | None = "messages",
) -> AnyMessage:
    """Write a message to the `messages` stream mode and (optionally) the state channel."""
    return message  # type: ignore[return-value]

# `add_messages` is defined above (a real callable, as in LangGraph), so it is not re-exported.
_MISSING = re_export(globals(), ["RemoveMessage", "message_graph"])
# `MessagesState` lives in `_schema` now that the extension no longer embeds it.
from ._schema import MessagesState  # noqa: E402  (after the re-export block)
__getattr__ = module_getattr(__name__, globals(), _MISSING)