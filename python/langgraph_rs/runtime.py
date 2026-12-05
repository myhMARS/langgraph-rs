"""LangGraph ``langgraph.runtime`` equivalents.

`Runtime` mirrors LangGraph's dataclass (`context`, `store`, `stream_writer`, `heartbeat`,
`previous`, `execution_info`, `server_info`, `control`), and `get_runtime()` builds it from the
extension's current-run context. Outside a run it returns `DEFAULT_RUNTIME`, like LangGraph.

`current_context()` / `current_runtime()` remain as the extension's lower-level accessors
(`current_runtime` returns the raw mapping).
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Callable, Generic, Protocol, TypeVar

from ._compat import NATIVE, module_getattr, re_export
from .store.base import BaseStore

__all__ = [
    "CONF",
    "CONFIG_KEY_RUNTIME",
    "BaseStore",
    "BaseUser",
    "ContextT",
    "DEFAULT_RUNTIME",
    "ExecutionInfo",
    "Runtime",
    "RunControl",
    "ServerInfo",
    "StreamWriter",
    "current_context",
    "current_runtime",
    "get_runtime",
]

CONF = "configurable"
CONFIG_KEY_RUNTIME = "__pregel_runtime"

ContextT = TypeVar("ContextT")


class BaseUser(Protocol):
    """Protocol for the authenticated user LangGraph exposes on `ServerInfo`."""

    @property
    def identity(self) -> str:
        """Stable identifier of the user."""
        ...

    @property
    def display_name(self) -> str | None:
        """Human-readable name."""
        ...

    @property
    def is_authenticated(self) -> bool:
        """Whether the request carried a valid identity."""
        ...

    @property
    def permissions(self) -> Any:
        """Permissions granted to this user."""
        ...


@dataclass
class ExecutionInfo:
    """Where the current node invocation sits in the run."""

    checkpoint_id: str | None = None
    checkpoint_ns: str = ""
    task_id: str | None = None
    thread_id: str | None = None
    run_id: str | None = None
    node_attempt: int = 1
    node_first_attempt_time: float | None = None

    def patch(self, **changes: Any) -> "ExecutionInfo":
        """Return a copy with the given fields replaced."""
        return replace(self, **changes)


@dataclass
class ServerInfo:
    """Deployment information (`assistant_id`, `graph_id`, `user`)."""

    assistant_id: str = ""
    graph_id: str | None = None
    user: BaseUser | None = None


def _no_op_stream_writer(*args: Any, **kwargs: Any) -> None:
    """Stream writer used outside a run (LangGraph's default)."""


def _no_op_heartbeat(*args: Any, **kwargs: Any) -> None:
    """Heartbeat used outside a run (LangGraph's default)."""


@dataclass
class Runtime(Generic[ContextT]):
    """Per-run information available from node code."""

    context: ContextT | None = None
    store: Any = None
    stream_writer: Callable[..., None] = _no_op_stream_writer
    heartbeat: Callable[..., None] = _no_op_heartbeat
    previous: Any = None
    execution_info: ExecutionInfo | None = None
    server_info: ServerInfo | None = None
    control: Any = None
    # Not part of LangGraph's dataclass: the extension also knows the namespace.
    namespace: str = ""

    def __post_init__(self) -> None:
        _ = field

    def merge(self, other: "Runtime[Any]") -> "Runtime[Any]":
        """Combine two runtimes, preferring the fields `other` set."""
        return Runtime(
            context=other.context or self.context,
            store=other.store or self.store,
            stream_writer=(
                other.stream_writer if other.stream_writer is not None else self.stream_writer
            ),
            heartbeat=other.heartbeat if other.heartbeat is not None else self.heartbeat,
            previous=other.previous or self.previous,
            execution_info=other.execution_info or self.execution_info,
            server_info=other.server_info or self.server_info,
            control=other.control or self.control,
            namespace=other.namespace or self.namespace,
        )

    def override(self, **overrides: Any) -> "Runtime[Any]":
        """Return a copy with the given fields replaced."""
        return replace(self, **overrides)

    def patch_execution_info(self, **changes: Any) -> "Runtime[Any]":
        """Return a copy whose execution info carries the changes."""
        if self.execution_info is None:
            raise RuntimeError("Cannot patch execution_info before it has been set")
        return replace(self, execution_info=self.execution_info.patch(**changes))

    @property
    def drain_requested(self) -> bool:
        """Whether the run was asked to stop taking new work."""
        control = self.control
        return bool(getattr(control, "drain_requested", False))

    @property
    def drain_reason(self) -> str | None:
        """Why the run is draining, when it is."""
        return getattr(self.control, "drain_reason", None)


DEFAULT_RUNTIME: Runtime = Runtime()

class RunControl:
    """Lets a supervisor ask a run to stop taking new work."""

    __slots__ = ("_drain_reason",)

    def __init__(self) -> None:
        self._drain_reason: str | None = None

    def request_drain(self, reason: str = "shutdown") -> None:
        self._drain_reason = reason

    @property
    def drain_requested(self) -> bool:
        return self._drain_reason is not None

    @property
    def drain_reason(self) -> str | None:
        return self._drain_reason

    def __repr__(self) -> str:
        return f"RunControl(drain_reason={self._drain_reason!r})"



def _native_stream_writer() -> Callable[..., None]:
    factory = getattr(NATIVE, "get_stream_writer", None)
    if factory is None:
        return _no_op_stream_writer
    try:
        writer = factory()
    except Exception:  # pragma: no cover - outside a node the factory raises
        return _no_op_stream_writer
    return writer if callable(writer) else _no_op_stream_writer


class _StoreBridge:
    """The runtime's store, with LangGraph's `BaseStore` op protocol on top of the native one.

    The engine hands out a native store object exposing `get`/`put`/`delete`/`search`; LangGraph code
    expects `batch`/`abatch` (and `isinstance(store, BaseStore)`) as well.
    """

    def __init__(self, inner: Any) -> None:
        object.__setattr__(self, "_inner", inner)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_inner"), name)

    def batch(self, ops: Any) -> list[Any]:
        from .store.base import GetOp, ListNamespacesOp, PutOp, SearchOp

        results: list[Any] = []
        for op in ops:
            if isinstance(op, GetOp):
                results.append(self._inner.get(tuple(op.namespace), op.key))
            elif isinstance(op, PutOp):
                if op.value is None:
                    self._inner.delete(tuple(op.namespace), op.key)
                else:
                    self._inner.put(tuple(op.namespace), op.key, op.value)
                results.append(None)
            elif isinstance(op, SearchOp):
                results.append(
                    self._inner.search(
                        tuple(op.namespace_prefix),
                        filter=op.filter,
                        limit=op.limit,
                        offset=op.offset,
                    )
                )
            elif isinstance(op, ListNamespacesOp):
                results.append(self._inner.list_namespaces())
            else:
                raise TypeError(f"unsupported store op {type(op).__name__}")
        return results

    async def abatch(self, ops: Any) -> list[Any]:
        return self.batch(ops)


try:  # LangGraph code checks `isinstance(runtime.store, BaseStore)`.
    from .store.base import BaseStore as _BaseStore

    _BaseStore.register(_StoreBridge)
except Exception:  # pragma: no cover - store module unavailable
    pass


def _native_heartbeat(*args: Any, **kwargs: Any) -> None:
    """`runtime.heartbeat()`: refresh the node's idle-timeout budget."""
    try:
        NATIVE._bump_progress()
    except Exception:  # pragma: no cover - outside a node there is nothing to refresh
        pass


def get_runtime(context: Any = None) -> Runtime:
    """Runtime for the current run.

    LangGraph raises outside a run (`Called get_config outside of a runnable context`), so we do the
    same instead of handing back a default that would hide a misplaced call.
    """
    raw = NATIVE.current_runtime()
    if raw is None:
        raise RuntimeError("Called get_config outside of a runnable context")
    context_value = context if context is not None else (raw or {}).get("context")
    thread_id = (raw or {}).get("thread_id")
    namespace = (raw or {}).get("namespace") or ""
    store: Any = None
    if (raw or {}).get("has_store"):
        try:
            from .store.base import BaseStore

            native_store = NATIVE.get_store()
            if native_store is None:
                store = None
            elif isinstance(native_store, BaseStore):
                store = native_store
            else:
                store = _StoreBridge(native_store)
        except Exception:  # pragma: no cover - store unavailable mid-teardown
            store = None
    control = None
    if (raw or {}).get("has_control"):
        try:
            control = NATIVE.current_control()
        except Exception:  # pragma: no cover - control unavailable mid-teardown
            control = None
    return Runtime(
        context=context_value,
        store=store,
        control=control,
        stream_writer=_native_stream_writer(),
        heartbeat=_native_heartbeat,
        execution_info=ExecutionInfo(
            thread_id=thread_id,
            checkpoint_ns=NATIVE.current_checkpoint_ns(),
            task_id=NATIVE.current_task_id(),  # type: ignore[attr-defined]
            node_attempt=NATIVE.current_attempt(),  # type: ignore[attr-defined]
            node_first_attempt_time=NATIVE.current_first_attempt_time(),  # type: ignore[attr-defined]
        ),
        namespace=namespace,
    )


# LangGraph's runtime module also re-exports these two helpers.
get_config = NATIVE.get_config

_MISSING = re_export(globals(), ["RunControl", "StreamWriter", "current_context", "current_runtime"])
__getattr__ = module_getattr(__name__, globals(), _MISSING)