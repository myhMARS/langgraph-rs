"""``langgraph_rs``: LangGraph-compatible imports backed by the Rust extension.

The native symbols are re-exported here, so ``langgraph_rs.StateGraph`` keeps working,
and the LangGraph module layout is available underneath::

    from langgraph_rs.graph import StateGraph, START, END
    from langgraph_rs.types import Command, Send, interrupt
    from langgraph_rs.checkpoint.memory import InMemorySaver

Switching an existing LangGraph program therefore only requires rewriting its
``from langgraph.<module> import ...`` lines to ``from langgraph_rs.<module> import ...``.
"""

from __future__ import annotations

from typing import Any, cast

try:  # the shim is built on LangChain's message, config and callback types
    import langchain_core as _langchain_core  # noqa: F401
except ModuleNotFoundError as _missing_dependency:  # pragma: no cover - environment problem
    raise ImportError(
        "langgraph_rs implements LangGraph's API on top of langchain-core types (messages, "
        "RunnableConfig, callbacks and graph rendering), so langchain-core must be importable.\n"
        "Install it with `pip install langchain-core`."
    ) from _missing_dependency

try:
    from . import langgraph_rs as _native
except ImportError as _native_error:  # pragma: no cover - environment problem, not a code path
    raise ImportError(
        "langgraph_rs: the compiled extension is not inside this package "
        f"(imported from {__file__}).\n"
        "Importing the repository's `python/` source tree directly does not work: it holds the shim "
        "but not the compiled module.\n"
        "Use the assembled package instead:\n"
        "  cargo build --release --features \"python\" && python python/build_package.py --release, "
        "then PYTHONPATH=<repo>/target/python\n"
        "  or install it: `uv sync` in .playground (or `maturin develop`)\n"
        "Remove `python/` from PYTHONPATH: it shadows the installed package."
    ) from _native_error
from .langgraph_rs import *  # noqa: F401,F403

# LangGraph's `Interrupt` is a dataclass. The native class carries the same attributes and
# equality; these field descriptors make `dataclasses.is_dataclass` / `dataclasses.fields`
# / `dataclasses.asdict` work as well.
import dataclasses as _dataclasses  # noqa: E402

if (Interrupt := globals().get("Interrupt")) is not None:  # type: ignore[assignment]
    _fields: dict[str, Any] = {}
    for _name in ("value", "id", "response_schema"):
        _field = cast(Any, _dataclasses.field(default=None))
        _field.name = _name
        _field.type = Any
        _field._field_type = _dataclasses._FIELD  # type: ignore[attr-defined]
        _fields[_name] = _field
    Interrupt.__dataclass_fields__ = _fields  # type: ignore[attr-defined]

from . import channels, pregel  # noqa: E402
from .graph._schema import MessagesState, _schema_from_class
from .graph.state import AsyncStateGraph, CompiledGraph, CompiledStateGraph, StateGraph
from .stream._stream import AsyncStream
from .graph.message import MessageGraph
# The compatibility classes carry LangGraph's Python-side surface (async twins, `batch`, ...), so
# they replace the plain native classes the star import above brought in.
from .checkpoint.memory import (  # noqa: E402
    AsyncInMemorySaver,
    InMemorySaver,
    MemorySaver,
)
from .store.memory import InMemoryStore, Store  # noqa: E402
from .cache.memory import InMemoryCache  # noqa: E402
from .prebuilt.tool_node import (
    InjectedState,
    InjectedStore,
    ToolCallTransformer,
    ToolNode,
    ToolRuntime,
    ValidationNode,
    tools_condition,
)

__all__ = [
    "AsyncStream",
    *[name for name in dir(_native) if not name.startswith("_")],
    "AsyncStateGraph",
    "MessagesState",
    "CompiledGraph",
    "CompiledStateGraph",
    "StateGraph",
    "InjectedState",
    "InjectedStore",
    "MessageGraph",
    "channels",
    "ToolRuntime",
    "ToolNode",
    "tools_condition",
    "ValidationNode",
]


from .prebuilt.chat_agent_executor import create_react_agent
from .func import entrypoint as entrypoint  # noqa: E402
from .func import task as task  # noqa: E402

def __getattr__(name: str) -> Any:
    try:
        return getattr(_native, name)
    except AttributeError:
        raise AttributeError(
            f"module 'langgraph_rs' has no attribute {name!r}"
        ) from None


def get_store() -> Any:
    """The store of the current run (LangGraph's `langgraph.config.get_store`).

    The star import above copies the native helper, which returns `None` outside a run;
    LangGraph raises there, so route callers through the configured wrapper.
    """
    from .config import get_store as _configured_store

    return _configured_store()


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(dir(_native)))


def _register_native_hooks() -> None:
    """Hand helpers to the extension so it never has to import this package."""
    try:
        from . import _compat, langgraph_rs as _native
        from .runtime import ExecutionInfo
        from .types import PregelTask
    except Exception:  # pragma: no cover - the extension is always present at runtime
        return
    register = getattr(_native, "_register_shim_hook", None)
    if register is None:  # pragma: no cover - older builds
        return
    from ._callbacks import LangChainCallbackHandler, StreamingLangChainCallbackHandler

    def callback_handler(model: Any = None, tags: Any = None, streaming: bool = False) -> Any:
        """Build the handler class LangGraph attaches to model calls."""
        cls = StreamingLangChainCallbackHandler if streaming else LangChainCallbackHandler
        return cls(model, tags)  # type: ignore[abstract]  # the body satisfies the hooks

    for name, value in (
        ("message_chunk", _compat.message_chunk),
        ("pregel_task", PregelTask),
        ("ExecutionInfo", ExecutionInfo),
        ("callback_handler", callback_handler),
    ):
        try:
            register(name, value)
        except Exception:  # pragma: no cover - defensive
            pass


_register_native_hooks()

# `GraphDrained` lives in `errors` (as in LangGraph). The native module also defines one; keep a
# single class so `except GraphDrained` works whichever spelling was imported.
try:  # pragma: no cover - the shim is always present at runtime
    from .errors import GraphDrained as GraphDrained  # noqa: F401
except Exception:  # pragma: no cover - defensive
    pass
