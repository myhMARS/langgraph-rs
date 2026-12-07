"""JSON encoding for the value types LangGraph persists through msgpack.

A checkpoint is JSON, so a `set`, `bytes`, `datetime`, `UUID`, enum member or dataclass instance has
no representation of its own. LangGraph solves that with msgpack extension types; this module uses a
tagged object instead — `{"__langgraph_rs_type__": kind, ...}` — which every saver can store and which
survives a process boundary, unlike the process-local reference used for values the engine cannot
describe at all.

The Rust bridge calls `encode` only for values that failed every plain-JSON path, and `decode` only
for mappings carrying the tag, so ordinary state never pays for this.
"""

from __future__ import annotations

import base64
import dataclasses
import datetime
import enum
import uuid
from typing import Any

TAG = "__langgraph_rs_type__"

_SCALARS = {
    datetime.datetime: "datetime",
    datetime.date: "date",
    datetime.time: "time",
}


def encode(value: Any) -> dict[str, Any] | None:
    """The tagged form of `value`, or None when this module does not describe it."""
    kind = type(value)

    if kind in (set, frozenset):
        tag = "set" if kind is set else "frozenset"
        return {TAG: tag, "items": [_roundtrip(item) for item in value]}
    if kind is bytes:
        return {TAG: "bytes", "b64": base64.b64encode(value).decode("ascii")}
    if kind is bytearray:
        return {TAG: "bytearray", "b64": base64.b64encode(bytes(value)).decode("ascii")}
    if kind in _SCALARS:
        return {TAG: _SCALARS[kind], "iso": value.isoformat()}
    if kind is uuid.UUID:
        return {TAG: "uuid", "value": str(value)}
    if isinstance(value, enum.Enum):
        if not _importable(kind):
            return None
        return {
            TAG: "enum",
            "module": kind.__module__,
            "qualname": kind.__qualname__,
            "member": value.name,
        }
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        if not _importable(kind):
            return None
        fields = {}
        for field in dataclasses.fields(value):
            try:
                fields[field.name] = _roundtrip(getattr(value, field.name))
            except Exception:
                # A property that raises, or a field removed at runtime: leave the value to the
                # engine's process-local reference instead of failing the node.
                return None
        return {
            TAG: "dataclass",
            "module": kind.__module__,
            "qualname": kind.__qualname__,
            "fields": fields,
        }
    return None


def _roundtrip(value: Any) -> Any:
    """A JSON view of one member of a tagged value.

    Members the engine already handles (dict, list, str, ...) are returned unchanged; the rest are
    tagged so a nested set inside a dataclass survives as well.
    """
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    tagged = encode(value)
    if tagged is not None:
        return tagged
    if isinstance(value, dict):
        return {str(key): _roundtrip(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_roundtrip(item) for item in value]
    return value


def decode(payload: dict[str, Any]) -> Any:
    """The Python value described by a tagged mapping, or None when it cannot be rebuilt."""
    kind = payload.get(TAG)

    if kind == "set":
        return {_rebuild(item) for item in payload.get("items", [])}
    if kind == "frozenset":
        return frozenset(_rebuild(item) for item in payload.get("items", []))
    if kind == "bytes":
        return base64.b64decode(payload.get("b64", ""))
    if kind == "bytearray":
        return bytearray(base64.b64decode(payload.get("b64", "")))
    if kind in ("datetime", "date", "time"):
        cls = getattr(datetime, kind)
        return cls.fromisoformat(payload["iso"])
    if kind == "uuid":
        return uuid.UUID(payload["value"])
    if kind == "enum":
        cls = _import(payload.get("module"), payload.get("qualname"))
        if cls is None:
            return None
        return cls[payload["member"]]
    if kind == "dataclass":
        cls = _import(payload.get("module"), payload.get("qualname"))
        if cls is None:
            return None
        fields = {name: _rebuild(item) for name, item in payload.get("fields", {}).items()}
        return cls(**fields)
    return None


def _importable(cls: type) -> bool:
    """Whether `module.qualname` can be resolved again, i.e. is not a local class.

    A class defined inside a function (`<locals>` in the qualname) has no import path, so it cannot
    be rebuilt after a restart; those values keep the process-local reference instead.
    """
    return "<locals>" not in getattr(cls, "__qualname__", "<locals>")


def _rebuild(value: Any) -> Any:
    if isinstance(value, dict) and TAG in value:
        rebuilt = decode(value)
        return value if rebuilt is None else rebuilt
    return value


def _import(module: Any, qualname: Any) -> Any:
    """Import `module.qualname`, or None when it is not importable in this process."""
    if not module or not qualname:
        return None
    try:
        import importlib

        target = importlib.import_module(module)
        for part in qualname.split("."):
            target = getattr(target, part)
        return target
    except Exception:
        return None