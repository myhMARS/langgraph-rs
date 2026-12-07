"""Bounded settle for tasks a node creates with `asyncio.create_task`.

Each node runs on a private event loop that is driven only while the node's coroutine runs, so a task
the node scheduled is left sitting on that loop when the node returns: it runs only if another node
happens to drive the same thread's loop later, and otherwise never runs at all. LangGraph has no such
loop of its own — a node's task keeps running on the caller's loop — so this cannot be aligned away
without replacing the bridge.

What this module does is bounded: after the node returns, give the loop a few turns so work that is
already schedulable completes, then report whatever is still pending instead of letting it vanish
silently.
"""

from __future__ import annotations

import asyncio
import warnings
from typing import Any

#: Turns given to the loop after a node returns. Each turn is `sleep(0)`, so this costs microseconds
#: and cannot wait for real I/O.
SETTLE_PASSES = 3

#: Tasks already reported, so a leftover task present across several nodes warns once.
_reported: set[int] = set()


def settle(loop: Any) -> int:
    """Run ready callbacks, warn about tasks that outlive the node, and return how many remain."""
    for _ in range(SETTLE_PASSES):
        try:
            loop.run_until_complete(asyncio.sleep(0))
        except Exception:  # pragma: no cover - the loop may already be closed
            return 0

    pending = []
    for task in asyncio.all_tasks(loop):
        if task.done():
            continue
        if id(task) in _reported:
            continue
        _reported.add(id(task))
        pending.append(task)
    if not pending:
        return 0

    names = ", ".join(sorted({_describe(task) for task in pending}))
    warnings.warn(
        f"a node left {len(pending)} pending task(s) ({names}) on its event loop; "
        "langgraph_rs drives each node on a loop of its own, so they will not run when the node "
        "returns. Await the work inside the node, or use get_stream_writer() to report progress.",
        RuntimeWarning,
        stacklevel=3,
    )
    return len(pending)


def _describe(task: Any) -> str:
    """The coroutine function's name, for the warning text."""
    coroutine = task.get_coro()
    name = getattr(coroutine, "__qualname__", None) or getattr(coroutine, "__name__", None)
    return str(name or "task")


def pending_tasks(loop: Any) -> int:
    """How many tasks the loop still owns (used by tests)."""
    return sum(1 for task in asyncio.all_tasks(loop) if not task.done())