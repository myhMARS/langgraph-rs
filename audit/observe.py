"""Normalization helpers so two engines' observable results can be compared exactly.

Random identifiers and wall-clock timestamps are reduced to shape markers; everything else
keeps its value so a diff points at the real difference.
"""
from __future__ import annotations

import dataclasses
import datetime as _dt
import re
import uuid
from typing import Any

_HEX = re.compile(r"^[0-9a-f]+$")
_UUIDish = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_ISO = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?([+-]\d{2}:\d{2}|Z)$")
_NS_ID = re.compile(r":([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{32})(?=\||$)")


def shape(value: Any) -> Any:
    """Replace a random identifier with a stable shape marker."""
    if value is None:
        return None
    if isinstance(value, uuid.UUID):
        return f"uuid:{value.version}"
    text = str(value)
    if _UUIDish.match(text):
        return f"uuid-like:{len(text)}"
    if _HEX.match(text):
        return f"hex:{len(text)}"
    if ":" in text and _NS_ID.search(text):
        return _NS_ID.sub(":<id>", text)
    return text


def value(obj: Any, depth: int = 0) -> Any:
    if depth > 8:
        return f"<deep {type(obj).__name__}>"
    if obj is None or isinstance(obj, (bool, int)):
        return obj
    if isinstance(obj, str):
        matched = _ISO.match(obj)
        if matched:
            fraction = matched.group(2) or ""
            return f"iso:{matched.group(3)}:frac{len(fraction) - 1 if fraction else 0}"
        if _UUIDish.match(obj):
            return f"uuid-like:{len(obj)}"
        if _HEX.match(obj) and 16 <= len(obj) <= 64:
            return f"hex:{len(obj)}"
        # Checkpoint namespaces are `node:task-id` segments joined with `|`; the id is random.
        if ":" in obj and _NS_ID.search(obj):
            return _NS_ID.sub(":<id>", obj)
        return obj
    if isinstance(obj, float):
        return obj
    if isinstance(obj, bytes):
        return {"bytes": len(obj)}
    if isinstance(obj, (bytearray, memoryview)):
        return {"bytes": len(bytes(obj))}
    if isinstance(obj, _dt.datetime):
        return {"datetime": obj.isoformat()}
    if isinstance(obj, _dt.date):
        return {"date": obj.isoformat()}
    if isinstance(obj, uuid.UUID):
        return shape(obj)
    if isinstance(obj, dict):
        return {str(k): value(v, depth + 1) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [value(v, depth + 1) for v in obj]
    if isinstance(obj, (set, frozenset)):
        return sorted((repr(value(v, depth + 1)) for v in obj))
    # LangGraph's `Interrupt` is a dataclass, the binding's is a plain object; both normalize to
    # the same field view (the random id becomes a shape marker).
    if type(obj).__name__ == "Interrupt" and hasattr(obj, "value"):
        return {"__type__": "Interrupt", **interrupt(obj)}
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return {
            "__type__": type(obj).__name__,
            **{
                f.name: value(getattr(obj, f.name), depth + 1)
                for f in dataclasses.fields(obj)
            },
        }
    # langchain messages and other pydantic models
    dump = getattr(obj, "model_dump", None)
    if callable(dump):
        try:
            data = dump()
        except Exception:  # noqa: BLE001
            data = None
        if isinstance(data, dict):
            return _message_like(obj, data, depth)
    if hasattr(obj, "_asdict"):
        try:
            data = obj._asdict()
        except Exception:  # noqa: BLE001
            data = None
        if isinstance(data, dict):
            return {"__type__": type(obj).__name__, **{k: value(v, depth + 1) for k, v in data.items()}}
    if hasattr(obj, "__dict__") and not isinstance(obj, type):
        data = {k: v for k, v in vars(obj).items() if not k.startswith("_")}
        if data:
            return {"__type__": type(obj).__name__, **{k: value(v, depth + 1) for k, v in data.items()}}
    return repr(obj)


def _message_like(obj: Any, data: dict[str, Any], depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {"__type__": type(obj).__name__}
    for key, val in data.items():
        if key == "id":
            out["id"] = shape(val)
        else:
            out[key] = value(val, depth + 1)
    return out


def config(cfg: Any) -> Any:
    if cfg is None:
        return None
    if isinstance(cfg, dict):
        conf = cfg.get("configurable", {})
        out = {}
        if "thread_id" in conf:
            out["thread_id"] = conf["thread_id"]
        if "checkpoint_ns" in conf:
            out["checkpoint_ns"] = shape(conf["checkpoint_ns"])
        if "checkpoint_id" in conf:
            out["checkpoint_id"] = shape(conf["checkpoint_id"])
        for key in ("metadata", "recursion_limit", "tags", "callbacks"):
            if key in cfg:
                out[key] = value(cfg[key])
        return out
    return value(cfg)


def interrupt(obj: Any) -> Any:
    from_ns = getattr(obj, "from_ns", None)
    return {
        "value": value(getattr(obj, "value", None)),
        "response_schema": value(getattr(obj, "response_schema", None)),
        "id": shape(getattr(obj, "id", None)),
        # `from_ns` is a classmethod on LangGraph's dataclass (and a method on the binding's
        # object); it is not per-interrupt data.
        "from_ns": "<callable>" if callable(from_ns) else value(from_ns),
    }


def task(obj: Any) -> Any:
    state = getattr(obj, "state", None)
    return {
        "id": shape(getattr(obj, "id", None)),
        "name": getattr(obj, "name", None),
        "path": value(getattr(obj, "path", None)),
        "error": value(getattr(obj, "error", None)),
        "interrupts": [interrupt(i) for i in (getattr(obj, "interrupts", None) or ())],
        "result": value(getattr(obj, "result", None)),
        "state": snapshot(state) if state is not None else None,
    }


def snapshot(obj: Any) -> Any:
    return {
        "values": value(getattr(obj, "values", None)),
        "next": value(getattr(obj, "next", None)),
        "config": config(getattr(obj, "config", None)),
        "parent_config": config(getattr(obj, "parent_config", None)),
        "metadata": value(getattr(obj, "metadata", None)),
        "created_at": value(getattr(obj, "created_at", None)),
        "tasks": [task(t) for t in (getattr(obj, "tasks", None) or ())],
        # Parallel tasks raise their interrupts concurrently; LangGraph does not promise an
        # order across tasks, so the snapshot-level list is compared by content.
        "interrupts": sorted(
            (interrupt(i) for i in (getattr(obj, "interrupts", None) or ())),
            key=repr,
        ),
    }


def history(app: Any, cfg: Any) -> list[Any]:
    return [snapshot(s) for s in app.get_state_history(cfg)]


def chunks(items: Any) -> list[Any]:
    return [value(item) for item in items]