"""Internal module kept for import compatibility.

LangGraph ships ``langgraph.checkpoint.serde.event_hooks``; the extension has no counterpart, so the
module exists only so ``import`` statements keep working."""

from __future__ import annotations

from typing import Any


def __getattr__(name: str) -> Any:
    raise AttributeError(
        f"module {__name__!r} has no attribute {name!r}: this LangGraph-internal module"
        " has no counterpart in the langgraph_rs extension"
    )
