"""Root-schema mode: LangGraph's ``StateGraph(dict)``.

LangGraph treats a plain ``dict`` state as **one** channel (``__root__``) holding the whole state:

- a node's return value *replaces* the state instead of merging key by key;
- two nodes writing in the same superstep raise ``InvalidUpdateError`` (``__root__`` takes one
  value per step);
- the submitted input is the root value itself, so every key survives until a node replaces it.

The extension's engine works on named channels, so this module adapts the boundary: inputs are
wrapped into ``{"__root__": state}``, nodes and routers see the plain dict, and their writes are
wrapped back. Nothing below the adapter knows about root mode.
"""

from __future__ import annotations

import inspect
from typing import Any

ROOT = "__root__"


def unwrap(values: Any) -> Any:
    """The root value of a channel map (``{}`` when the run has not written it yet)."""
    if isinstance(values, dict):
        return values.get(ROOT, {})
    return values


def wrap_input(value: Any) -> Any:
    """Wrap a caller's state into the root channel (``None`` stays ``None``)."""
    if value is None:
        return None
    return {ROOT: value}


def wrap_values(values: Any) -> Any:
    """Wrap a state patch into the root channel."""
    return {ROOT: values}


def unwrap_values(values: Any) -> Any:
    """Unwrap a channel map into the plain state."""
    return unwrap(values)


def unwrap_chunk(mode: str, chunk: Any) -> Any:
    """Rewrite one stream chunk of `values`/`updates` mode into the root shape."""
    if mode == "values":
        return unwrap(chunk)
    if mode == "updates" and isinstance(chunk, dict):
        return {
            node: (unwrap(payload) if isinstance(payload, dict) and ROOT in payload else payload)
            for node, payload in chunk.items()
        }
    return chunk


def _wrap_send(send: Any) -> Any:
    """A `Send` target receives the root value, so wrap its argument."""
    from ..types import Send

    if isinstance(send, Send):
        return Send(send.node, {ROOT: send.arg})
    return send


def _wrap_result(result: Any) -> Any:
    """Turn a node's return value into root-channel writes."""
    if result is None:
        return None
    from ..types import Command, Send

    if isinstance(result, Command):
        update = result.update
        return Command(
            update={ROOT: update} if update is not None else None,
            goto=_wrap_sends(result.goto),
            resume=result.resume,
            graph=result.graph,
        )
    if isinstance(result, Send):
        return _wrap_send(result)
    if isinstance(result, (list, tuple)):
        return type(result)(_wrap_send(item) for item in result)
    if isinstance(result, dict):
        return {ROOT: result}
    return result


def _wrap_sends(target: Any) -> Any:
    if target is None:
        return None
    if isinstance(target, (list, tuple)):
        return type(target)(_wrap_send(item) for item in target)
    return _wrap_send(target)


def wrap_router(router: Any) -> Any:
    """A router sees the plain state; its `Send` arguments carry the root value."""
    if router is None:
        return None
    if inspect.iscoroutinefunction(router):
        async def arouter(values: Any, *args: Any, **kwargs: Any) -> Any:
            return _wrap_sends(await router(unwrap(values), *args, **kwargs))

        return arouter

    def wrapped(values: Any, *args: Any, **kwargs: Any) -> Any:
        return _wrap_sends(router(unwrap(values), *args, **kwargs))

    return wrapped


def wrap_action(action: Any) -> Any:
    """A node sees the plain state and its return value replaces the root."""
    if action is None:
        return None
    if inspect.iscoroutinefunction(action):
        async def aaction(values: Any, *args: Any, **kwargs: Any) -> Any:
            return _wrap_result(await action(unwrap(values), *args, **kwargs))

        return aaction

    def wrapped(values: Any, *args: Any, **kwargs: Any) -> Any:
        return _wrap_result(action(unwrap(values), *args, **kwargs))

    return wrapped

#: Modes whose chunks carry state that has to be unwrapped in root mode.
_STATE_MODES = {"values", "updates"}


def map_chunks(chunks: Any, modes: Any) -> Any:
    """Yield `chunks` with `values`/`updates` payloads unwrapped."""
    multi = isinstance(modes, (list, tuple))
    single = None
    if multi:
        single = modes[0] if len(modes) == 1 else None
    else:
        single = modes or "updates"
    for chunk in chunks:
        if (
            isinstance(chunk, tuple)
            and len(chunk) == 2
            and isinstance(chunk[0], str)
            and chunk[0] in _STATE_MODES
        ):
            yield (chunk[0], unwrap_chunk(chunk[0], chunk[1]))
            continue
        if isinstance(single, str) and single in _STATE_MODES:
            yield unwrap_chunk(single, chunk)
            continue
        yield chunk
