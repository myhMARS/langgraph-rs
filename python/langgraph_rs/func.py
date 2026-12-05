"""LangGraph ``langgraph.func`` equivalents.

The functional API (`entrypoint` / `task`) is implemented by the extension; the other names are
re-exported for import compatibility. LangGraph's own internal machinery (`Pregel`, `PregelNode`,
`ChannelWrite`, …) raises when used, because the extension runs its own engine.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import contextvars
import dataclasses
import functools
import inspect
import time
import warnings
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Generic, TypeVar, cast, get_args, get_origin, overload

if TYPE_CHECKING:  # names bound at runtime by `re_export` below
    from .langgraph_rs import TimeoutPolicy

from ._compat import fill_unsupported, module_getattr, re_export
from .cache.base import BaseCache
from .channels import EphemeralValue, LastValue
from .checkpoint.base import BaseCheckpointSaver
from .store.base import BaseStore
from .types import DeprecatedKwargs, StreamMode
from .warnings import LangGraphDeprecatedSinceV05, LangGraphDeprecatedSinceV10

from typing import Unpack

__all__ = [
    "Any",
    "Awaitable",
    "BaseCache",
    "BaseCheckpointSaver",
    "BaseStore",
    "CACHE_NS_WRITES",
    "CachePolicy",
    "Callable",
    "ChannelWrite",
    "ChannelWriteEntry",
    "ContextT",
    "DeprecatedKwargs",
    "END",
    "EphemeralValue",
    "Generic",
    "LangGraphDeprecatedSinceV05",
    "LangGraphDeprecatedSinceV10",
    "LastValue",
    "MISSING",
    "P",
    "PREVIOUS",
    "Pregel",
    "PregelNode",
    "R",
    "RetryPolicy",
    "S",
    "START",
    "Sequence",
    "StreamMode",
    "SyncAsyncFuture",
    "T",
    "TimeoutPolicy",
    "TypeVar",
    "Unpack",
    "cast",
    "coerce_timeout_policy",
    "dataclass",
    "entrypoint",
    "functools",
    "get_args",
    "get_origin",
    "get_runnable_for_entrypoint",
    "identifier",
    "inspect",
    "is_async_callable",
    "overload",
    "sync_timeout_unsupported",
    "task",
    "timedelta",
    "warnings",
]

CACHE_NS_WRITES = "__pregel_ns_writes"
PREVIOUS = "__previous__"
MISSING = object()

# Generic parameters LangGraph re-exports from `pregel._call` / `langgraph.typing`.
ContextT = TypeVar("ContextT")
P = TypeVar("P")
R = TypeVar("R")
S = TypeVar("S")
T = TypeVar("T")


async def is_async_callable(func: Any) -> bool:

    import inspect as _inspect

    return _inspect.iscoroutinefunction(func)


def identifier(obj: Any) -> str:

    return getattr(obj, "__name__", None) or type(obj).__name__


def coerce_timeout_policy(policy: Any) -> Any:

    import numbers

    if policy is None or hasattr(policy, "run_timeout") or hasattr(policy, "idle_timeout"):
        return policy
    if isinstance(policy, numbers.Real):
        return TimeoutPolicy(run_timeout=float(policy))
    raise TypeError(f"cannot coerce {type(policy).__name__} into a TimeoutPolicy")


def sync_timeout_unsupported() -> None:

    raise RuntimeError(
        "timeouts are only supported for async graphs; use ainvoke/astream or remove the timeout"
    )


class _EntrypointRunnable:
    """Minimal ``Runnable``-like wrapper around an entrypoint callable."""

    def __init__(self, func: Any) -> None:
        self.func = func
        functools.update_wrapper(self, func)  # type: ignore[arg-type]  # the wrapper is callable

    def invoke(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
        if config is not None:
            return self.func(input, config=config)
        return self.func(input)

    async def ainvoke(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
        result = self.invoke(input, config=config)
        if inspect.isawaitable(result):
            return await result
        return result


def get_runnable_for_entrypoint(func: Any) -> Any:
    """Wrap an entrypoint callable so it exposes `invoke` / `ainvoke`."""

    return _EntrypointRunnable(func)


# Real adapters are re-exported by the extension; names it does not implement become
# placeholders that raise with an explanation when used.
from . import langgraph_rs as _ext  # the compiled extension module

_NATIVE_ENTRYPOINT = _ext.entrypoint
_NATIVE_TASK = _ext.task

_MISSING = re_export(
    globals(),
    [
        "CachePolicy",
        "END",
        "RetryPolicy",
        "START",
        "TimeoutPolicy",
        "entrypoint",
        "task",
    ],
)
fill_unsupported(
    globals(),
    [name for name in ("Pregel", "PregelNode", "ChannelWrite", "ChannelWriteEntry", "SyncAsyncFuture") if name not in globals()],
    hint="The extension runs its own engine; use the compiled graph returned by StateGraph.compile().",
)
__getattr__ = module_getattr(__name__, globals(), _MISSING)


class _Resolved:
    """A finished task result, shaped like LangGraph's future."""

    __slots__ = ("_value",)

    def __init__(self, value: Any) -> None:
        self._value = value

    def result(self) -> Any:
        return self._value

    async def aresult(self) -> Any:
        return self._value

    def __await__(self) -> Any:
        async def _wait() -> Any:
            return self._value

        return _wait().__await__()


class _TaskProxy:
    """LangGraph hands back a future for every task call; the engine may resolve eagerly."""

    __slots__ = ("_handle", "_cache_policy", "_name")

    def __init__(self, handle: Any, cache_policy: Any = None, name: str = "task") -> None:
        self._handle = handle
        self._cache_policy = cache_policy
        self._name = name

    def _record(self, value: Any) -> None:
        """Report the task result to the functional stream currently running, if any."""
        active = _CURRENT_TASKS.get()
        if active is not None:
            active.append((self._name, value))

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        active = _CURRENT_CACHE.get()
        policy = self._cache_policy
        key = None
        if active is not None and policy is not None:
            name = getattr(self._handle, "name", None) or getattr(
                self._handle, "__name__", "task"
            )
            key = ("task", name, _cache_key(policy, args, kwargs))
            hit = _cache_lookup(active, key)
            if hit is not _CACHE_MISS:
                self._record(hit)
                return _Resolved(hit)
        outcome = self._handle(*args, **kwargs)
        if hasattr(outcome, "result") or hasattr(outcome, "aresult"):
            value = outcome.result() if hasattr(outcome, "result") else outcome
            if active is not None and policy is not None and key is not None:
                _cache_store(active, key, value, policy)
            self._record(value)
            return outcome
        if active is not None and policy is not None and key is not None:
            _cache_store(active, key, outcome, policy)
        self._record(outcome)
        return _Resolved(outcome)

    def __getattr__(self, item: str) -> Any:
        return getattr(self._handle, item)


def task(
    __func_or_none__: Any = None,
    *,
    name: str | None = None,
    retry_policy: Any = None,
    cache_policy: Any = None,
    timeout: Any = None,
    **kwargs: Any,
) -> Any:
    """LangGraph's ``task`` decorator (usable bare or with options)."""

    def decorate(function: Any) -> Any:
        return _TaskProxy(
            _NATIVE_TASK(function, name),
            cache_policy,
            str(name or getattr(function, "__name__", "task") or "task"),
        )

    if __func_or_none__ is None:
        return decorate
    if callable(__func_or_none__):
        return decorate(__func_or_none__)
    raise TypeError("task() expects a callable or keyword options")


def _resolve_value(value: Any) -> Any:
    """Resolve task futures inside a returned value, as LangGraph does for entrypoint results."""
    if isinstance(value, _Resolved):
        return value.result()
    if isinstance(value, dict):
        return {key: _resolve_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_resolve_value(item) for item in value)
    result = getattr(value, "result", None)
    if callable(result) and type(value).__name__ in ("SyncAsyncFuture", "Future", "_TaskFuture"):
        return _resolve_value(result())
    return value


_ENTRYPOINT_VALUE = "__entrypoint_value__"
_ENTRYPOINT_INPUT = "__entrypoint_input__"
_ENTRYPOINT_SAVE = "__entrypoint_save__"

# Functional-API caches: LangGraph stores task/entrypoint results in the `BaseCache` passed to
# `entrypoint(cache=...)`. The extension's cache object is engine-facing, so the shim keeps the
# Python-visible task entries in a side table keyed by the cache instance.
_FUNCTIONAL_CACHES: dict[int, dict[Any, tuple[Any, float | None]]] = {}
_CURRENT_CACHE: contextvars.ContextVar = contextvars.ContextVar("langgraph_rs_cache", default=None)
_CURRENT_TASKS: contextvars.ContextVar = contextvars.ContextVar(
    "langgraph_rs_tasks", default=None
)
_CACHE_MISS = object()


def _stable(value: Any) -> Any:
    if isinstance(value, dict):
        return tuple(sorted((key, _stable(item)) for key, item in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_stable(item) for item in value)
    try:
        hash(value)
    except TypeError:
        return repr(value)
    return value


def _cache_key(policy: Any, args: tuple, kwargs: dict) -> Any:
    key_func = getattr(policy, "key_func", None)
    if callable(key_func):
        try:
            return ("custom", _stable(key_func(*args, **kwargs)))
        except TypeError:
            try:
                return ("custom", _stable(key_func(args)))
            except Exception:  # noqa: BLE001 - fall back to the default key
                pass
        except Exception:  # noqa: BLE001
            pass
    return ("args", _stable(args), _stable(kwargs))


def _cache_lookup(cache: dict, key: Any) -> Any:
    entry = cache.get(key)
    if entry is None:
        return _CACHE_MISS
    value, expires = entry
    if expires is not None and time.time() >= expires:
        cache.pop(key, None)
        return _CACHE_MISS
    return value


def _cache_store(
    cache: dict[Any, Any] | None, key: Any, value: Any, policy: Any
) -> None:
    if cache is None:
        return
    ttl = getattr(policy, "ttl", None)
    expires = time.time() + ttl if isinstance(ttl, (int, float)) else None
    cache[key] = (value, expires)


class _EntrypointFinal:
    """LangGraph's `entrypoint.final(value, save)` primitive."""

    __slots__ = ("value", "save")

    def __init__(self, value: Any = None, save: Any = None) -> None:
        self.value = value
        self.save = save

    def __repr__(self) -> str:
        return f"entrypoint.final(value={self.value!r}, save={self.save!r})"


def _entrypoint_final(value: Any = None, save: Any = None) -> _EntrypointFinal:
    """Return a value to the caller while checkpointing a different `save` value."""
    return _EntrypointFinal(value=value, save=save)


class _EntrypointValue:
    """Adapts LangGraph's value-in/value-out entrypoint onto a graph with one value channel.

    The engine runs graphs over mapping states; LangGraph's functional API passes the input value
    straight to the decorated function and returns its result, so this adapter translates at the
    boundary (input -> channel, channel -> result).
    """

    def __init__(
        self, compiled: Any, name: str = "entrypoint", task_log: list | None = None
    ) -> None:
        self._compiled = compiled
        self._name = name
        self._task_log = task_log if task_log is not None else []
        self._last_task_log: dict[Any, list[tuple[str, Any]]] = {}

    # --- translation helpers -------------------------------------------------
    def _to_state(self, value: Any) -> Any:
        from .types import Command

        if isinstance(value, Command):
            # A resumed run keeps its command untouched.
            return value
        return {_ENTRYPOINT_INPUT: value}

    def _visible(self, values: Any) -> Any:
        if isinstance(values, dict):
            if "__interrupt__" in values:
                return {"__interrupt__": values["__interrupt__"]}
            return values.get(_ENTRYPOINT_VALUE)
        return values

    def _from_state(self, state: Any) -> Any:
        if not isinstance(state, dict):
            return state
        return self._visible(state)

    def _from_chunk(self, chunk: Any) -> Any:
        return self._from_state(chunk)

    def _map_next(self, next_nodes: Any) -> tuple[str, ...]:
        return tuple(
            self._name if node in ("__start__", "entrypoint") else node
            for node in (next_nodes or ())
        )

    def _map_snapshot(self, snapshot: Any) -> Any:
        values = getattr(snapshot, "values", None)
        if isinstance(values, dict):
            snapshot = snapshot._replace(values=self._visible(values))
        next_nodes = getattr(snapshot, "next", ())
        if next_nodes:
            snapshot = snapshot._replace(next=self._map_next(next_nodes))
        tasks = getattr(snapshot, "tasks", None)
        if tasks:
            mapped = []
            for task in tasks:
                try:
                    name = self._name if getattr(task, "name", None) == "entrypoint" else task.name
                    path = tuple(
                        self._name if part == "entrypoint" else part
                        for part in getattr(task, "path", ())
                    )
                    task = task._replace(name=name, path=path)
                except Exception:  # pragma: no cover - unusual task objects
                    pass
                mapped.append(task)
            snapshot = snapshot._replace(tasks=tuple(mapped))
        return snapshot

    @staticmethod
    def _thread_key(config: Any) -> Any:
        try:
            return config["configurable"]["thread_id"]
        except Exception:
            return None

    @staticmethod
    def _is_resume(value: Any) -> bool:
        from .types import Command

        return isinstance(value, Command) and getattr(value, "resume", None) is not None

    def _visible_tasks(
        self, value: Any, config: Any, recorded: list[tuple[str, Any]]
    ) -> list[tuple[str, Any]]:
        tasks = list(recorded)
        key = self._thread_key(config)
        previous = self._last_task_log.get(key)
        if self._is_resume(value) and previous:
            # Tasks before the interrupt replay eagerly in this extension; LangGraph suppresses
            # their already-finished updates on resume, so drop the matching prefix.
            index = 0
            while (
                index < len(tasks)
                and index < len(previous)
                and tasks[index] == previous[index]
            ):
                index += 1
            tasks = tasks[index:]
        self._last_task_log[key] = list(recorded)
        return tasks

    def _collect_stream(
        self, value: Any, config: Any, kwargs: dict[str, Any]
    ) -> tuple[list[Any], list[tuple[str, Any]]]:
        chunks = list(
            self._compiled.stream(self._to_state(value), config=config, **kwargs)
        )
        return chunks, self._visible_tasks(value, config, self._task_log)

    async def _collect_astream(
        self, value: Any, config: Any, kwargs: dict[str, Any]
    ) -> tuple[list[Any], list[tuple[str, Any]]]:
        chunks: list[Any] = []
        async for chunk in self._compiled.astream(
            self._to_state(value), config=config, **kwargs
        ):
            chunks.append(chunk)
        return chunks, self._visible_tasks(value, config, self._task_log)

    @staticmethod
    def _interrupts(chunks: list[Any]) -> list[Any]:
        return [
            {"__interrupt__": chunk["__interrupt__"]}
            for chunk in chunks
            if isinstance(chunk, dict) and "__interrupt__" in chunk
        ]

    def _entrypoint_value(self, chunks: list[Any]) -> tuple[bool, Any]:
        value = None
        found = False
        for chunk in chunks:
            if not isinstance(chunk, dict):
                continue
            if _ENTRYPOINT_VALUE in chunk:
                value, found = chunk[_ENTRYPOINT_VALUE], True
            payload = chunk.get("entrypoint")
            if isinstance(payload, dict) and _ENTRYPOINT_VALUE in payload:
                value, found = payload[_ENTRYPOINT_VALUE], True
        return found, value

    def _emit(
        self,
        chunks: list[Any],
        recorded: list[tuple[str, Any]],
        mode: Any,
    ) -> list[Any]:
        if mode == "values":
            interrupts = self._interrupts(chunks)
            if interrupts:
                return interrupts
            found, value = self._entrypoint_value(chunks)
            return [value] if found else []
        if mode in (None, "updates"):
            emitted: list[Any] = [{name: value} for name, value in recorded]
            interrupts = self._interrupts(chunks)
            if interrupts:
                emitted.extend(interrupts)
                return emitted
            found, value = self._entrypoint_value(chunks)
            if found:
                emitted.append({self._name: value})
            return emitted
        return [self._from_chunk(chunk) for chunk in chunks]

    # --- the Pregel-like surface LangGraph's entrypoint exposes --------------
    def invoke(self, value: Any, config: Any = None, **kwargs: Any) -> Any:
        result = self._compiled.invoke(self._to_state(value), config=config, **kwargs)
        return self._from_state(result)

    async def ainvoke(self, value: Any, config: Any = None, **kwargs: Any) -> Any:
        result = await self._compiled.ainvoke(
            self._to_state(value), config=config, **kwargs
        )
        return self._from_state(result)

    def stream(self, value: Any, config: Any = None, **kwargs: Any) -> Any:
        chunks, recorded = self._collect_stream(value, config, kwargs)
        yield from self._emit(chunks, recorded, kwargs.get("stream_mode", "updates"))

    async def astream(self, value: Any, config: Any = None, **kwargs: Any) -> Any:
        chunks, recorded = await self._collect_astream(value, config, kwargs)
        for chunk in self._emit(chunks, recorded, kwargs.get("stream_mode", "updates")):
            yield chunk

    def resume(self, thread_id: str, value: Any = None, **kwargs: Any) -> Any:
        """Convenience wrapper for `invoke(Command(resume=value), config)`."""
        result = self._compiled.resume(thread_id, value, **kwargs)
        return self._from_state(result)

    def get_state(self, config: Any) -> Any:
        return self._map_snapshot(self._compiled.get_state(config))

    def get_state_history(self, config: Any, **kwargs: Any) -> Any:
        snapshots = list(self._compiled.get_state_history(config, **kwargs))
        mapped = []
        dropped = 0
        # Snapshots arrive newest first; walk them oldest first so the step correction and the
        # dropped functional input-loop rows line up with LangGraph's two-step-per-run history.
        for snapshot in reversed(snapshots):
            metadata = dict(getattr(snapshot, "metadata", None) or {})
            if (
                metadata.get("source") == "loop"
                and getattr(snapshot, "next", ())
                and self._visible(getattr(snapshot, "values", None)) is None
            ):
                dropped += 1
                continue
            step = metadata.get("step")
            if isinstance(step, int):
                metadata["step"] = step - dropped
            snapshot = self._map_snapshot(snapshot)
            mapped.append(snapshot._replace(metadata=metadata))
        return list(reversed(mapped))

    def update_state(self, config: Any, values: Any, **kwargs: Any) -> Any:
        return self._compiled.update_state(config, self._to_state(values), **kwargs)

    def with_config(self, config: Any = None, **kwargs: Any) -> Any:
        return self._compiled.with_config(config, **kwargs)

    def __or__(self, other: Any) -> Any:
        return self._compiled.__or__(other)

    def __getattr__(self, item: str) -> Any:
        return getattr(self._compiled, item)


def entrypoint(
    *args: Any,
    checkpointer: Any = None,
    store: Any = None,
    cache: Any = None,
    context_schema: Any = None,
    cache_policy: Any = None,
    retry_policy: Any = None,
    timeout: Any = None,
    **kwargs: Any,
) -> Any:
    """LangGraph's ``entrypoint`` decorator (bare, or with compiler options)."""
    del retry_policy, timeout, kwargs
    function = None
    if args:
        candidate = args[0]
        if callable(candidate) and not hasattr(candidate, "get_tuple"):
            function = candidate
        else:
            checkpointer = candidate if checkpointer is None else checkpointer

    def decorate(function: Any) -> Any:
        from .graph.state import StateGraph

        # `entrypoint.final(value, save)` keeps the caller-visible result and the checkpointed
        # `previous` value in separate channels.
        graph = StateGraph(
            {
                _ENTRYPOINT_INPUT: "last_value",
                _ENTRYPOINT_SAVE: "last_value",
                _ENTRYPOINT_VALUE: "last_value",
            },
            input_schema=[_ENTRYPOINT_INPUT],
            output_schema=[_ENTRYPOINT_VALUE],
        )

        try:
            import inspect as _inspect

            accepts_previous = "previous" in _inspect.signature(function).parameters
        except (TypeError, ValueError):  # pragma: no cover - C callables
            accepts_previous = False

        active_cache = (
            _FUNCTIONAL_CACHES.setdefault(id(cache), {}) if cache is not None else None
        )
        task_log: list[tuple[str, Any]] = []

        def node(state: Any) -> Any:
            task_log.clear()
            current = state.get(_ENTRYPOINT_INPUT) if isinstance(state, dict) else state
            previous = state.get(_ENTRYPOINT_SAVE) if isinstance(state, dict) else None
            entry_key = None
            if active_cache is not None and cache_policy is not None:
                entry_key = (
                    "entrypoint",
                    id(function),
                    _cache_key(cache_policy, (current,), {}),
                )
                hit = _cache_lookup(active_cache, entry_key)
                if hit is not _CACHE_MISS:
                    value, save = hit
                    return {_ENTRYPOINT_VALUE: value, _ENTRYPOINT_SAVE: save}
            token = _CURRENT_CACHE.set(active_cache) if active_cache is not None else None
            tasks_token = _CURRENT_TASKS.set(task_log)
            try:
                if accepts_previous:
                    result = function(current, previous=previous)
                else:
                    result = function(current)
            finally:
                _CURRENT_TASKS.reset(tasks_token)
                if token is not None:
                    _CURRENT_CACHE.reset(token)
            result = _resolve_value(result)
            if isinstance(result, _EntrypointFinal):
                value, save = result.value, result.save
            else:
                value = save = result
            if entry_key is not None:
                _cache_store(active_cache, entry_key, (value, save), cache_policy)
            return {_ENTRYPOINT_VALUE: value, _ENTRYPOINT_SAVE: save}

        graph.add_node("entrypoint", node)
        graph.set_entry_point("entrypoint")
        graph.set_finish_point("entrypoint")
        compiled = graph.compile(
            checkpointer=checkpointer, store=store, context_schema=context_schema
        )
        return _EntrypointValue(
            compiled, getattr(function, "__name__", "entrypoint"), task_log
        )

    if function is not None:
        # Used as `@entrypoint` / `entrypoint(fn, ...)`.
        return decorate(function)
    return decorate


entrypoint.final = _entrypoint_final  # type: ignore[attr-defined]  # LangGraph's primitive
