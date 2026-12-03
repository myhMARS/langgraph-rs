"""Rehydrate `tools` stream events so they match LangGraph's payloads.

The engine emits `tool-finished` with the message as a plain dict (that is what travels through the
Rust/Python boundary). LangGraph yields a real ``ToolMessage`` object, so this module converts that
payload on the Python side — and only for `tools`-mode chunks.
"""

from __future__ import annotations

from typing import Any

TOOL_MODE = "tools"


def _message_from_dict(payload: Any) -> Any:
    """Turn a serialized `role="tool"` message into a ``ToolMessage``."""
    if not isinstance(payload, dict) or payload.get("role") != "tool":
        return payload
    try:
        from langchain_core.messages import ToolMessage
    except Exception:  # pragma: no cover - langchain-core is optional
        return payload
    kwargs: dict[str, Any] = {
        "content": payload.get("content", ""),
        "tool_call_id": payload.get("tool_call_id", ""),
    }
    if payload.get("id"):
        kwargs["id"] = payload["id"]
    if payload.get("name"):
        kwargs["name"] = payload["name"]
    if payload.get("status"):
        kwargs["status"] = payload["status"]
    return ToolMessage(**kwargs)


def convert(payload: Any) -> Any:
    """Convert one `tools` payload (a dict with an `event` key)."""
    if isinstance(payload, dict) and payload.get("event") == "tool-finished":
        output = payload.get("output")
        message = _message_from_dict(output)
        if message is not output:
            return {**payload, "output": message}
    return payload


def _maybe_convert(chunk: Any, multi: bool) -> Any:
    # `version="v2"` parts wrap the payload: `{"type": "tools", "ns": ..., "data": {...}}`.
    if isinstance(chunk, dict) and chunk.get("type") == TOOL_MODE and isinstance(chunk.get("data"), dict):
        return {**chunk, "data": convert(chunk["data"])}
    # `(mode, payload)` when several modes were requested.
    if multi and isinstance(chunk, tuple) and len(chunk) == 2 and isinstance(chunk[0], str):
        mode, payload = chunk
        return (mode, convert(payload) if mode == TOOL_MODE else payload)
    # `(namespace, payload)` from `subgraphs=True`.
    if isinstance(chunk, tuple) and len(chunk) == 2 and isinstance(chunk[0], tuple):
        return (chunk[0], _maybe_convert(chunk[1], multi))
    return convert(chunk)


def map_chunks(chunks: Any, modes: Any) -> Any:
    """Yield `chunks` with `tools` payloads converted when that mode was requested."""
    requested = list(modes) if isinstance(modes, (list, tuple)) else [modes]
    if TOOL_MODE not in requested:
        yield from chunks
        return
    multi = isinstance(modes, (list, tuple))
    for chunk in chunks:
        yield _maybe_convert(chunk, multi)