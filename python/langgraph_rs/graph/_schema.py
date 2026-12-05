"""Schema normalisation done in Python before the builder sees a dict.

The extension used to embed this code as a Python string and call back into it; the normalisation
now happens here so the native builder only ever receives a plain ``{channel: spec}`` mapping.
"""

from __future__ import annotations

import typing
from typing import Any

from ._state_model import field_names, is_model_schema


class MessagesState(dict):
    """LangGraph's built-in single-channel state (an append-only message list)."""

    __annotations__ = {"messages": typing.Annotated[list, "add_messages"]}


#: Types whose no-argument constructor is LangGraph's starting value for an annotated channel
#: (`BinaryOperatorAggregate` initialises `self.value = typ()`).
_DEFAULTABLE = (bool, int, float, str, list, dict)


def _annotation_default(annotation: Any) -> Any:
    """The value a `BinaryOperatorAggregate` channel starts from, when it has one.

    ``Annotated[list, operator.add]`` starts at ``[]`` in LangGraph, so an unwritten channel is
    still visible in snapshots. Types with no JSON form (``set``, ``frozenset``) get no default
    here: the extension's state is JSON, so seeding them would invent a representation.
    """
    if annotation in _DEFAULTABLE:
        try:
            return annotation()
        except Exception:  # pragma: no cover - the constructors above cannot fail
            return None
    return None


def _schema_from_class(cls: Any) -> dict[str, Any]:
    """Turn a ``TypedDict``/dataclass schema into ``{channel: reducer}``.

    ``typing.get_type_hints`` resolves PEP 563 string annotations (``from __future__ import
    annotations`` maps every annotation to a string), which a plain ``__annotations__`` walk would
    silently treat as a last-value channel.
    """
    try:
        annotations = typing.get_type_hints(cls, include_extras=True)
    except Exception:
        annotations = {}
        for base in reversed(getattr(cls, "__mro__", [cls])):
            annotations.update(getattr(base, "__annotations__", {}))
    out: dict[str, Any] = {}
    for name, annotation in annotations.items():
        reducer: Any = "last_value"
        if getattr(annotation, "__name__", None) == "IsLastStep":
            reducer = "is_last_step"
        elif getattr(annotation, "__name__", None) == "RemainingSteps":
            reducer = "remaining_steps"
        elif typing.get_origin(annotation) is typing.Annotated:
            args = typing.get_args(annotation)
            reducer = args[1] if len(args) > 1 else "last_value"
            # LangGraph's managed values are `Annotated[..., <Manager>]`; the engine knows them
            # by name, not as reducer callables.
            manager = getattr(reducer, "__name__", "")
            if manager == "RemainingStepsManager":
                reducer = "remaining_steps"
            elif manager == "IsLastStepManager":
                reducer = "is_last_step"
            # `Annotated[int, Field(...)]` (Pydantic) carries metadata that is not a reducer.
            # Only functions/channel specs/channel classes reduce; anything else is a plain value.
            elif not _is_reducer_spec(reducer):
                reducer = "last_value"
            default = _annotation_default(args[0])
            if default is not None and callable(reducer):
                # A callable reducer has no type of its own; hand the engine the channel default
                # LangGraph would derive from the annotation.
                reducer = {"__reducer__": reducer, "__default__": default}
        out[name] = reducer
    return out


def _is_reducer_spec(spec: Any) -> bool:
    """Whether an `Annotated` metadata item names a channel reducer."""
    if isinstance(spec, str):
        return True
    if getattr(spec, "__channel_spec__", None) is not None:
        return True
    try:
        from ..channels import BaseChannel as _BaseChannel

        base_channel: Any = _BaseChannel
    except Exception:  # pragma: no cover - channels always import in practice
        base_channel = None
    if base_channel is not None and (
        isinstance(spec, base_channel)
        or (isinstance(spec, type) and issubclass(spec, base_channel))
    ):
        return True
    return callable(spec)


def channel_objects(schema: Any) -> dict[str, Any]:
    """Build channel instances for a declared schema (LangGraph builder `channels`).

    The engine only needs reducer specs; introspection still reports channel objects, so the
    same normalized spec is mapped back onto the shim's `BaseChannel` classes.
    """
    from ..channels import (
        AnyValue,
        BinaryOperatorAggregate,
        EphemeralValue,
        LastValue,
        LastValueAfterFinish,
        NamedBarrierValue,
        NamedBarrierValueAfterFinish,
        Topic,
        UntrackedValue,
    )
    from .message import add_messages

    normalized = normalize_schema(schema) or {}
    channels: dict[str, Any] = {}
    for name, spec in normalized.items():
        if isinstance(spec, dict):
            custom = spec.get("__custom_channel__")
            if custom is not None:
                channels[name] = custom
                continue
            reducer = spec.get("__reducer__")
            if reducer is not None:
                channels[name] = BinaryOperatorAggregate(
                    type(spec.get("__default__")) if "__default__" in spec else None,  # type: ignore[arg-type]
                    reducer,
                )
                continue
            kind = spec.get("__channel__")
            if kind == "ephemeral_value":
                channels[name] = EphemeralValue(bool(spec.get("guard", True)))
            elif kind == "untracked_value":
                channels[name] = UntrackedValue(bool(spec.get("guard", True)))
            elif kind == "topic":
                channels[name] = Topic(
                    list, accumulate=bool(spec.get("accumulate", True))
                )
            elif kind == "named_barrier":
                channels[name] = NamedBarrierValue(
                    object, set(spec.get("names") or ())
                )
            elif kind == "named_barrier_after_finish":
                channels[name] = NamedBarrierValueAfterFinish(
                    object, set(spec.get("names") or ())
                )
            elif kind == "last_value":
                channels[name] = LastValue()
            else:
                channels[name] = LastValue()
            continue
        if spec in ("messages", "add_messages"):
            channels[name] = BinaryOperatorAggregate(list, add_messages)
        elif spec == "any_value":
            channels[name] = AnyValue()
        elif spec == "ephemeral_value":
            channels[name] = EphemeralValue()
        elif spec == "untracked_value":
            channels[name] = UntrackedValue()
        elif spec == "topic_current":
            channels[name] = Topic(list, accumulate=False)
        elif spec == "last_value_after_finish":
            channels[name] = LastValueAfterFinish()
        elif callable(spec):
            channels[name] = BinaryOperatorAggregate(None, spec)  # type: ignore[arg-type]
        else:
            channels[name] = LastValue()
    return channels


def channel_names(schema: Any) -> list[str] | None:
    """Field names for an input/output/private schema declaration.

    LangGraph spells these as a TypedDict/dataclass/Pydantic class; the extension also accepts a
    sequence of channel names (and a channel mapping), so both spellings work.
    """
    if schema is None:
        return None
    if isinstance(schema, dict):
        return [str(key) for key in schema]
    if isinstance(schema, (list, tuple, set, frozenset)):
        return [str(name) for name in schema]
    if isinstance(schema, type) and is_model_schema(schema):
        return field_names(schema)
    if isinstance(schema, type):
        return list(_schema_from_class(schema))
    raise TypeError(
        "input_schema/output_schema/private_schema must be a TypedDict, dataclass, Pydantic "
        f"model, or a sequence of channel names; got {type(schema).__name__}"
    )


def _is_custom_channel(spec: Any) -> bool:
    """Whether ``spec`` is a `BaseChannel` subclass that overrides `update`/`get`."""
    try:
        from ..channels import BaseChannel
    except Exception:  # pragma: no cover - channels always import in practice
        return False
    if not (isinstance(spec, type) and issubclass(spec, BaseChannel)):
        if not isinstance(spec, BaseChannel):
            return False
        kind = type(spec)
    else:
        kind = spec
    for name in ("update", "get"):
        if getattr(kind, name, None) is not getattr(BaseChannel, name, None):
            return True
    return False


def normalize_schema(schema: Any) -> Any:
    """Return the dict the native builder expects, marking custom channels.

    ``None`` stays ``None`` (a dynamic schema); a class schema is expanded here; a channel that
    implements its own merge is wrapped in ``{"__custom_channel__": channel}`` so the engine does
    not have to know about the shim's base class.
    """
    if schema is None:
        return None
    if not isinstance(schema, dict):
        schema = _schema_from_class(schema)
    normalized: dict[str, Any] = {}
    for name, spec in schema.items():
        # A reducer function may name its engine channel (`add_messages` -> "messages").
        marker = getattr(spec, "__channel_spec__", None)
        if marker is not None:
            spec = marker
        normalized[name] = {"__custom_channel__": spec} if _is_custom_channel(spec) else spec
    return normalized
