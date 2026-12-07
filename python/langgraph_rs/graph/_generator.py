"""Generator nodes.

LangGraph wraps a node callable in ``RunnableLambda``, whose ``_invoke`` drains a generator
function and folds the yielded chunks with ``_ChunkAccumulator``: a chunk is added to the running
value with ``+`` when it supports that, and replaces the value when it does not. For the common
case — a node that yields dicts — that means *the last yielded mapping is the node's output*,
because ``dict + dict`` raises ``TypeError``. For a node that yields message chunks the chunks add,
so they merge into one message.

``langgraph_rs`` calls nodes through the native bridge, which expects a return value rather than a
generator object, so the same fold is applied here before the callable reaches the engine.
"""

from __future__ import annotations

import functools
import inspect
from typing import Any, AsyncIterator, Iterator


def _fold(chunks: Iterator[Any]) -> Any:
    """LangGraph's ``_ChunkAccumulator(stop_after_unaddable=False)`` over an iterator."""
    value: Any = None
    for chunk in chunks:
        if value is None:
            value = chunk
            continue
        try:
            value = value + chunk
        except TypeError:
            value = chunk
    return value


async def _afold(chunks: AsyncIterator[Any]) -> Any:
    value: Any = None
    async for chunk in chunks:
        if value is None:
            value = chunk
            continue
        try:
            value = value + chunk
        except TypeError:
            value = chunk
    return value


def drive_generator(action: Any) -> Any:
    """Turn a generator node into the callable the engine expects.

    A plain function is returned unchanged, so this is safe to call on every node registration.
    """
    if action is None:
        return action
    if inspect.isasyncgenfunction(action):

        @functools.wraps(action)
        async def anode(state: Any, *args: Any, **kwargs: Any) -> Any:
            return await _afold(action(state, *args, **kwargs))

        anode._langgraph_generator_driver = True  # type: ignore[attr-defined]
        return anode
    if inspect.isgeneratorfunction(action):

        @functools.wraps(action)
        def node(state: Any, *args: Any, **kwargs: Any) -> Any:
            return _fold(action(state, *args, **kwargs))

        node._langgraph_generator_driver = True  # type: ignore[attr-defined]
        return node
    return action