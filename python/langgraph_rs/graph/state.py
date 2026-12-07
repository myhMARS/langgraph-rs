"""``langgraph.graph.state`` equivalents."""

from __future__ import annotations

import dataclasses

import asyncio
import time
import inspect
from abc import ABCMeta
from typing import Any, AsyncIterator, Iterator, Sequence

from langchain_core.runnables import Runnable

from .._compat import _native, module_getattr, re_export
from ..channels import BaseChannel, BinaryOperatorAggregate
from ..types import All, CachePolicy


@dataclasses.dataclass
class StateNodeSpec:
    """LangGraph's builder node entry (`StateGraph.nodes[name]`)."""

    runnable: Any
    metadata: Any = None
    input_schema: Any = None
    retry_policy: Any = None
    cache_policy: Any = None
    is_error_handler: bool = False
    error_handler_node: Any = None
    ends: Any = ()
    defer: bool = False
    timeout: Any = None
    trace_policy: Any = None


class _NodeRunnable:
    """Small repr-compatible stand-in for LangGraph's wrapped node callable."""

    def __init__(self, name: str, action: Any) -> None:
        self.name = name
        self.action = action

    def __repr__(self) -> str:
        return (
            f"{self.name}(tags=None, recurse=True, explode_args=False, "
            "func_accepts={})"
        )


@dataclasses.dataclass
class PregelNode:
    """LangGraph's compiled `PregelNode` surface (the fields users introspect)."""

    bound: Any = None
    channels: Any = ()
    triggers: Any = ()
    metadata: Any = None
    tags: Any = None
    retry_policy: Any = None
    cache_policy: Any = None
    timeout: Any = None
    is_error_handler: bool = False
    node: Any = None

__all__ = [
    "All",
    "AsyncStateGraph",
    "BaseChannel",
    "BinaryOperatorAggregate",
    "BranchSpec",
    "CachePolicy",
    "ChannelRead",
    "CompiledGraph",
    "CompiledStateGraph",
    "END",
    "START",
    "StateGraph",
]


try:  # LangChain's renderable graph, when available
    from langchain_core.runnables.graph import Graph as _LcGraph, Node as _LcNode
except Exception:  # pragma: no cover - langchain-core is optional
    _LcGraph = None  # type: ignore[assignment,misc]
    _LcNode = None  # type: ignore[assignment,misc]


if _LcGraph is not None:

    class Graph(_LcGraph):  # type: ignore[misc,valid-type]
        """LangGraph's renderable graph, plus the `to_dict()` helper this package adds."""

        _description: dict[str, Any] = {}

        def to_dict(self) -> dict[str, Any]:
            """The raw description the graph was built from (nodes, edges, conditional edges)."""
            return self._description

else:  # pragma: no cover - without langchain-core `get_graph` returns the native object
    Graph = Any  # type: ignore[misc,assignment]


class ChannelRead:
    """Marker telling the engine which channels a branch reads (LangGraph internal)."""

    __slots__ = ("channel",)

    def __init__(self, channel: str = "") -> None:
        self.channel = channel

    def __repr__(self) -> str:
        return f"ChannelRead({self.channel!r})"


class BranchSpec:
    """A conditional edge specification (LangGraph internal)."""

    __slots__ = ("path", "ends")

    def __init__(self, path: Any = None, ends: Any = None) -> None:
        self.path = path
        self.ends = ends

    def __repr__(self) -> str:
        return f"BranchSpec(path={self.path!r}, ends={self.ends!r})"


_MISSING = re_export(globals(), ["END", "START", "StateGraph"])

_NATIVE_COMPILED = _native.CompiledGraph

# LangGraph's `invoke`/`stream` keywords that the extension cannot honour per run. They are
# rejected loudly instead of being silently dropped: each of them changes run behaviour.
_UNSUPPORTED_RUN_KWARGS = {
    "interrupt_before": "declare `interrupt_before` when compiling the graph",
    "interrupt_after": "declare `interrupt_after` when compiling the graph",
    "output_keys": "select the outgoing state in the graph's schema",
}

# Keyword arguments that only matter to LangGraph's internal streaming/printing and do not change
# the result, so they are accepted and ignored. `invoke` returns the final state either way, and
# `version` only selects the event protocol that `invoke` does not expose.
_IGNORED_RUN_KWARGS = {"print_mode", "debug", "stream_mode", "version", "subgraphs"}

# Per-method allow-lists: the native graph accepts these (plus its own `thread_id` convenience).
_COMMON_KWARGS = ("thread_id", "context", "control", "checkpoint_ns")
_INVOKE_KWARGS = _COMMON_KWARGS
_STREAM_KWARGS = _COMMON_KWARGS + ("stream_mode", "subgraphs", "version", "live_sink")
_BATCH_KWARGS = ("thread_id", "context")


def _check_kwargs(kwargs: dict[str, Any]) -> None:
    for name, guidance in _UNSUPPORTED_RUN_KWARGS.items():
        if kwargs.get(name) is not None:
            kwargs.pop(name)
            raise NotImplementedError(
                f"`{name}` is not supported on a run; {guidance} instead"
            )


def _with_durability(config: Any, durability: Any) -> Any:
    if durability is None:
        return config
    merged = dict(config or {})
    if isinstance(durability, str):
        merged["durability"] = durability
        return merged
    # LangGraph accepts a `Durability`-like object; only its name is meaningful here.
    name = getattr(durability, "value", None) or getattr(durability, "name", None)
    if isinstance(name, str):
        merged["durability"] = name
    return merged


def _call_kwargs(
    config: Any,
    durability: Any,
    kwargs: dict[str, Any],
    allowed: Sequence[str] = _COMMON_KWARGS,
    context_schema: Any = None,
) -> dict[str, Any]:
    """Split LangGraph's keyword arguments into those the extension forwards and those it drops."""
    _check_kwargs(kwargs)
    call: dict[str, Any] = {"config": _with_durability(config, durability)}
    for name in allowed:
        if name in kwargs:
            value = kwargs.pop(name)
            if name == "context":
                value = _coerce_context(context_schema, value)
            call[name] = value
    for name in list(kwargs):
        if name in _IGNORED_RUN_KWARGS:
            kwargs.pop(name)
    if kwargs:
        unknown = ", ".join(sorted(kwargs))
        raise TypeError(f"unexpected keyword argument(s): {unknown}")
    return call


def _json_schema_for(schema: Any) -> Any:
    """Turn a declared type into the JSON schema the extension stores."""
    try:
        from pydantic import TypeAdapter
    except Exception as error:  # pragma: no cover - pydantic ships with langchain-core
        raise NotImplementedError(
            "a typed `input_schema=` needs pydantic; pass a JSON schema dict instead"
        ) from error
    return TypeAdapter(schema).json_schema()


def _coerce_context(schema: Any, context: Any) -> Any:
    """Build the declared context schema from a mapping, like LangGraph's `_coerce_context`.

    A dataclass schema turns `{"user_id": "u2"}` into `Ctx(user_id="u2")`; anything else (a
    `TypedDict`, no schema, an instance) is passed through unchanged.
    """
    if context is None or schema is None or not isinstance(context, dict):
        return context
    if dataclasses.is_dataclass(schema):
        return schema(**context)  # type: ignore[operator]  # a dataclass is callable
    if isinstance(schema, type):
        try:
            from pydantic import BaseModel

            if issubclass(schema, BaseModel):
                return schema(**context)
        except Exception:  # pragma: no cover - pydantic ships with langchain-core
            pass
    return context


def _thread_id_of(config: Any) -> str | None:
    """Read ``configurable.thread_id`` from a LangGraph config dict."""
    if not isinstance(config, dict):
        return None
    configurable = config.get("configurable") or {}
    value = configurable.get("thread_id") if isinstance(configurable, dict) else None
    return value if isinstance(value, str) else None


def _dispatch_lifecycle(graph: Any, config: Any) -> None:
    """Drain the run's recorded transitions and hand them to ``GraphCallbackHandler``s.

    The engine records pause/resume events into a queue (LangGraph's loop does the same); this is
    the single place that turns them into callbacks, once per run and with a run id.
    """
    try:
        events = graph.take_lifecycle_events()
    except Exception:  # pragma: no cover - a graph without the queue
        return
    if not events:
        return
    from uuid import uuid4

    from ..callbacks import (
        GraphInterruptEvent,
        GraphResumeEvent,
        get_sync_graph_callback_manager_for_config,
    )

    try:
        manager = get_sync_graph_callback_manager_for_config(config or {}, run_id=uuid4())
    except Exception:  # pragma: no cover - a broken config must not break the run
        return
    if not manager.handlers:
        return
    for event in events:
        namespace = tuple(part for part in str(event.get("namespace") or "").split("|") if part)
        if event.get("kind") == "resume":
            payload = GraphResumeEvent(
                run_id=manager.run_id,
                status=event.get("status") or "pending",
                checkpoint_id=event.get("checkpoint_id") or "",
                checkpoint_ns=namespace,
            )
            try:
                manager.on_resume(payload)
            except Exception:  # pragma: no cover - a broken handler must not break the run
                pass
        else:
            interrupt_payload = GraphInterruptEvent(
                run_id=manager.run_id,
                status=event.get("status") or "pending",
                checkpoint_id=event.get("checkpoint_id") or "",
                checkpoint_ns=namespace,
                interrupts=tuple(event.get("interrupts") or ()),
            )
            try:
                manager.on_interrupt(interrupt_payload)
            except Exception:  # pragma: no cover
                pass


def _is_compiled_action(action: Any) -> bool:
    """Whether a node argument is a compiled graph (it handles its own state conversion)."""
    compiled = globals().get("CompiledStateGraph")
    if compiled is not None and isinstance(action, compiled):
        return True
    for name in ("CompiledGraph", "CompiledStateGraph"):
        cls = getattr(_native, name, None)
        if isinstance(cls, type) and isinstance(action, cls):
            return True
    return False


class StateGraph(_native.StateGraph):
    """Rust builder whose ``compile()`` returns the ``Runnable`` facade.

    The native method returns the engine object; wrapping happens here so the extension never has
    to call back into Python to build the facade. The schema is normalised here too: class schemas
    are expanded and custom channels marked, so the engine only sees plain data.
    """

    def __new__(
        cls,
        state_schema: Any = None,
        input_schema: Any = None,
        output_schema: Any = None,
        private_schema: Any = None,
        managed_values: bool = False,
        context_schema: Any = None,
    ) -> "StateGraph":
        # The native constructor is `tp_new`, so normalisation has to happen here (before the
        # engine sees the schema); a subclass `__init__` would run too late.
        from ._root import ROOT as _ROOT
        from ._schema import channel_names, normalize_schema
        from ._state_model import is_model_schema

        # LangGraph's `StateGraph(dict)` is one `__root__` channel holding the whole state; the
        # adapter in `_root` wraps inputs/outputs so nodes still see a plain dict.
        root_state = state_schema is dict
        input_channels = channel_names(input_schema)
        output_channels = channel_names(output_schema)
        private_channels = channel_names(private_schema)
        normalized = {_ROOT: "last_value"} if root_state else normalize_schema(state_schema)
        # LangGraph turns `RemainingSteps` / `IsLastStep` annotations on automatically; there is no
        # separate build flag, so declaring either channel is the trigger.
        manages_values = managed_values or any(
            spec in ("remaining_steps", "is_last_step") for spec in normalized.values()
        )
        instance = super().__new__(
            cls,
            normalized,
            input_channels,
            output_channels,
            private_channels,
            manages_values,
        )
        instance._builder_root_state = root_state
        # Kept for the compiled graph's introspection surface (`schema_to_mapper`, ...).
        instance._builder_schema = state_schema
        # LangGraph nodes (and routers) receive a dataclass/Pydantic instance for these schemas.
        instance._builder_state_model = state_schema if is_model_schema(state_schema) else None
        instance._builder_outputs = output_channels
        instance._builder_handlers = {}
        # Introspection structures LangGraph keeps on the builder.
        from ._schema import channel_objects as _channel_objects

        _channels = _channel_objects(state_schema)
        instance._builder_nodes = {}
        instance._builder_plain_edges = set()
        instance._builder_branches = {}
        instance._builder_channels = _channels
        try:
            instance._builder_schemas = (
                {state_schema: _channels} if state_schema is not None else {}
            )
        except TypeError:
            # Mapping/list schemas are not hashable; they have no LG `schemas` key.
            instance._builder_schemas = {}
        instance._builder_compiled = False
        # LangGraph takes the runtime context schema on the builder and carries it into `compile`.
        instance._builder_context_schema = context_schema
        # LangGraph keeps the raw schemas on the builder for introspection (`graph.input_schema`).
        instance._builder_input_schema = input_schema if input_schema is not None else state_schema
        instance._builder_output_schema = (
            output_schema if output_schema is not None else state_schema
        )
        instance._builder_managed = manages_values
        instance._builder_private_schema = private_schema
        instance._builder_entry = None
        instance._builder_finish = None
        instance._builder_raw_actions = {}
        # `add_messages` (and its channel-spec marker) identifies a chat-message channel.
        instance._builder_messages_keys = [
            key
            for key, spec in (normalize_schema(state_schema) or {}).items()
            if spec in ("messages", "add_messages")
            or getattr(spec, "__channel_spec__", None) == "messages"
        ]
        return instance

    @property
    def nodes(self) -> dict[str, Any]:
        """Node name to `StateNodeSpec`, like LangGraph's builder."""
        return getattr(self, "_builder_nodes", {})

    @property
    def edges(self) -> set[Any]:
        """Plain edges as `(start, end)` pairs."""
        return {
            (start, end)
            for start, end, conditional in getattr(self, "_edge_order", [])
            if not conditional
        }

    @property
    def branches(self) -> dict[str, Any]:
        """Conditional-edge declarations, keyed by source node."""
        return getattr(self, "_builder_branches", {})

    @property
    def channels(self) -> dict[str, Any]:
        """Channel instances declared by the state schema."""
        return getattr(self, "_builder_channels", {})

    @property
    def schemas(self) -> dict[Any, Any]:
        """Schema class to its channel mapping."""
        return getattr(self, "_builder_schemas", {})

    @property
    def waiting_edges(self) -> set[Any]:
        """Edges whose target node has not been added yet."""
        nodes = set(self.nodes)
        return {
            edge
            for edge in self.edges
            if edge[1] not in nodes and edge[1] not in ("__start__", "__end__")
        }

    @property
    def compiled(self) -> bool:
        """Whether `compile()` has already been called on this builder."""
        return getattr(self, "_builder_compiled", False)

    @property
    def state_schema(self) -> Any:
        """The state schema passed to the builder (LangGraph exposes it for introspection)."""
        return getattr(self, "_builder_schema", None)

    @property
    def input_schema(self) -> Any:
        """The input schema, defaulting to the state schema like LangGraph."""
        return getattr(self, "_builder_input_schema", self.state_schema)

    @property
    def output_schema(self) -> Any:
        """The output schema, defaulting to the state schema like LangGraph."""
        return getattr(self, "_builder_output_schema", self.state_schema)

    @property
    def context_schema(self) -> Any:
        """The runtime context schema carried into `compile()`."""
        return getattr(self, "_builder_context_schema", None)

    def _record_node(self, name: Any, action: Any, kwargs: dict[str, Any], *, hidden: bool = False) -> None:
        nodes = getattr(self, "_builder_nodes", None)
        if nodes is None:
            return
        nodes[str(name)] = StateNodeSpec(
            runnable=_NodeRunnable(str(name), action),
            metadata=kwargs.get("metadata"),
            input_schema=kwargs.get("input_schema") or self.state_schema,
            retry_policy=kwargs.get("retry_policy"),
            cache_policy=kwargs.get("cache_policy"),
            is_error_handler=hidden,
            ends=kwargs.get("ends") or (),
            defer=bool(kwargs.get("defer", False)),
            timeout=kwargs.get("timeout"),
            trace_policy=kwargs.get("trace_policy"),
        )

    def add_node(  # type: ignore[override]  # accepts a callable error_handler
        self, name: Any, action: Any = None, **kwargs: Any
    ) -> Any:
        """Register nodes, translating LangGraph's callable `error_handler` into a handler node.

        LangGraph synthesises `__error_handler__<node>` and routes the failure there, so the
        handler sees the state and its update replaces the node's result; the branch then ends.
        """
        # LangGraph rejects a duplicate name as soon as it is registered.
        names = self.__dict__.setdefault("_node_names", set())
        key = str(name)
        if key in names:
            raise ValueError(f"Node `{key}` already present.")
        names.add(key)
        self.__dict__.setdefault("_node_order", []).append(key)
        self.__dict__.setdefault("_builder_raw_actions", {})[key] = action
        # A generator node yields its writes; the engine wants one value, so fold them the way
        # LangGraph's RunnableLambda does before any of the wrappers below see the callable.
        from ._generator import drive_generator

        action = drive_generator(action)
        action = _with_runtime(action)
        if _is_compiled_action(action):
            self.__dict__.setdefault("_child_facades", {})[key] = action
        schema_model = getattr(self, "_builder_state_model", None)
        if schema_model is not None and not _is_compiled_action(action):
            from ._state_model import wrap_action as wrap_state_action

            action = wrap_state_action(action, schema_model)
        messages_keys = getattr(self, "_builder_messages_keys", None)
        if messages_keys and not _is_compiled_action(action):
            action = _coerce_message_writes(action, messages_keys)
        if getattr(self, "_builder_root_state", False):
            from ._root import wrap_action

            action = wrap_action(action)
        # `set_node_defaults` applies to nodes registered afterwards.
        defaults = getattr(self, "_node_defaults", None)
        if defaults:
            for key, value in defaults.items():
                if value is not None and key not in kwargs:
                    kwargs[key] = value
        # LangGraph coerces a boolean `cache_policy`: `True` means the default policy, `False` means
        # no caching. The engine takes the policy object itself.
        cache_policy = kwargs.get("cache_policy")
        if isinstance(cache_policy, bool):
            kwargs["cache_policy"] = _native.CachePolicy() if cache_policy else None
        # LangGraph takes a type here; the extension stores a JSON schema. Convert so both spellings
        # work, and keep accepting an explicit schema dict.
        input_schema = kwargs.get("input_schema")
        if isinstance(input_schema, type):
            kwargs["input_schema"] = _json_schema_for(input_schema)
        timeout = kwargs.get("timeout")
        if timeout is not None:
            # LangGraph accepts seconds / `timedelta` / `TimeoutPolicy`; the engine takes the
            # policy object, so plain durations are wrapped here.
            if not isinstance(timeout, _native.TimeoutPolicy):
                kwargs["timeout"] = _native.TimeoutPolicy(run_timeout=timeout)
            if not inspect.iscoroutinefunction(action):
                self.__dict__.setdefault("_sync_timeouts", {})[str(name)] = True
        handler = kwargs.get("error_handler")
        handlers = getattr(self, "_builder_handlers", None)
        if handler is not None and not isinstance(handler, str) and callable(handler):
            hidden = f"__error_handler__{name}"
            if schema_model is not None and not _is_compiled_action(handler):
                from ._state_model import wrap_action as wrap_state_action

                handler = wrap_state_action(handler, schema_model)
            super().add_node(hidden, handler)
            self._record_node(hidden, handler, kwargs, hidden=True)
            if handlers is not None:
                handlers[str(name)] = handler
            self.__dict__.setdefault("_builder_raw_actions", {})[hidden] = handler
            return super().add_node(name, action, **{**kwargs, "error_handler": hidden})
        if handlers is not None and handler is not None:
            handlers[str(name)] = handler
        self._record_node(name, action, kwargs)
        return super().add_node(name, action, **kwargs)

    def add_subgraph(self, name: Any, graph: Any) -> Any:
        """Embed a compiled subgraph (extension helper) and keep its facade for introspection."""
        result = super().add_subgraph(name, graph)
        self.__dict__.setdefault("_child_facades", {})[str(name)] = graph
        return result

    def set_entry_point(self, key: Any) -> Any:
        self.__dict__["_builder_entry"] = str(key)
        return super().set_entry_point(key)

    def set_finish_point(self, key: Any) -> Any:
        self.__dict__["_builder_finish"] = str(key)
        return super().set_finish_point(key)

    def add_edge(self, start_key: Any, end_key: Any) -> Any:
        """Record edge declaration order so `get_graph()` matches LangGraph's ordering."""
        if isinstance(start_key, (list, tuple)):
            result = super().add_join_edge(list(start_key), end_key)
            for source in start_key:
                self.__dict__.setdefault("_edge_order", []).append(
                    (source, end_key, False)
                )
            return result
        result = super().add_edge(start_key, end_key)
        self.__dict__.setdefault("_edge_order", []).append((start_key, end_key, False))
        return result

    def add_conditional_edges(self, source: Any, path: Any, path_map: Any = None) -> Any:
        """Record branch declaration order alongside the plain edges."""
        if getattr(self, "_builder_root_state", False):
            from ._root import wrap_router

            path = wrap_router(path)
        schema_model = getattr(self, "_builder_state_model", None)
        if schema_model is not None and callable(path) and not _is_compiled_action(path):
            from ._state_model import wrap_router as wrap_state_router

            path = wrap_state_router(path, schema_model)
        result = super().add_conditional_edges(source, path, path_map)
        branches = getattr(self, "_builder_branches", None)
        if branches is not None:
            branches.setdefault(str(source), {})["path"] = path
            if path_map is not None:
                branches[str(source)]["path_map"] = path_map
        targets: list[Any] = []
        if isinstance(path_map, dict):
            for value in path_map.values():
                targets.extend(value if isinstance(value, (list, tuple)) else [value])
        elif isinstance(path_map, (list, tuple)):
            targets.extend(path_map)
        if targets:
            for target in targets:
                self.__dict__.setdefault("_edge_order", []).append((source, target, True))
        else:
            self.__dict__.setdefault("_edge_order", []).append((source, None, True))
        return result

    def set_conditional_entry_point(self, router: Any) -> Any:
        """A conditional entry router sees the same state object a node does."""
        schema_model = getattr(self, "_builder_state_model", None)
        if schema_model is not None and callable(router) and not _is_compiled_action(router):
            from ._state_model import wrap_router as wrap_state_router

            router = wrap_state_router(router, schema_model)
        return super().set_conditional_entry_point(router)

    def add_sequence(self, nodes: Any) -> Any:
        """Add a chain of nodes, each wired to the next, like LangGraph's `add_sequence`."""
        items = list(nodes)
        names: list[str] = []
        for item in items:
            if isinstance(item, tuple):
                name, action = item
                self.add_node(name, action)
                names.append(str(name))
            else:
                action = item
                name = getattr(action, "__name__", f"node_{len(names)}")
                self.add_node(name, action)
                names.append(str(name))
        for source, target in zip(names, names[1:]):
            self.add_edge(source, target)
        return self

    def set_node_defaults(
        self,
        *,
        retry_policy: Any = None,
        cache_policy: Any = None,
        error_handler: Any = None,
        timeout: Any = None,
    ) -> Any:
        """Apply defaults to nodes added afterwards (LangGraph's `set_node_defaults`)."""
        self._node_defaults = {
            "retry_policy": retry_policy,
            "cache_policy": cache_policy,
            "error_handler": error_handler,
            "timeout": timeout,
        }
        return self

    def validate(self, interrupt: Any = None) -> Any:
        """Compile-time validation without running: raises `ValueError` when the graph is invalid."""
        del interrupt
        self.compile()
        return self

    def compile(  # type: ignore[override]  # keyword-only, same behaviour as the native method
        self,
        checkpointer: Any = None,
        *,
        recursion_limit: int | None = None,
        interrupt_before: Sequence[str] | None = None,
        interrupt_after: Sequence[str] | None = None,
        cache: Any = None,
        store: Any = None,
        name: str | None = None,
        context_schema: Any = None,
        transformers: Sequence[Any] | None = None,
        **kwargs: Any,
    ) -> "CompiledStateGraph":
        # LangGraph refuses a timeout on a synchronous node: the thread cannot be cancelled, so a
        # timeout would abandon work instead of stopping it.
        sync_timeouts = getattr(self, "_sync_timeouts", None) or {}
        if sync_timeouts:
            name = sorted(sync_timeouts)[0]
            raise ValueError(
                "Node timeouts are only supported for async nodes because sync Python execution "
                f"cannot be safely cancelled in-process. Node {name!r} is sync."
            )
        if context_schema is None:
            declared = getattr(self, "_builder_context_schema", None)
            if declared is not None:
                context_schema = declared
        compiled = CompiledStateGraph(
            _call_native_compile(
                super().compile,
                dict(
                    checkpointer=checkpointer,
                    recursion_limit=recursion_limit,
                    interrupt_before=interrupt_before,
                    interrupt_after=interrupt_after,
                    cache=cache,
                    store=store,
                    name=name,
                    context_schema=context_schema,
                    transformers=transformers,
                    **kwargs,
                ),
            ),
            schema_class=getattr(self, "_builder_schema", None),
            output_names=getattr(self, "_builder_outputs", None),
            error_handlers=getattr(self, "_builder_handlers", None),
            edge_order=getattr(self, "_edge_order", None),
            messages_keys=getattr(self, "_builder_messages_keys", None),
            root_state=getattr(self, "_builder_root_state", False),
            child_facades=getattr(self, "_child_facades", None),
            node_names=getattr(self, "_node_order", None),
            input_schema=getattr(self, "_builder_input_schema", None),
            output_schema=getattr(self, "_builder_output_schema", None),
            node_specs=getattr(self, "_builder_nodes", None),
        )
        # `invoke(context={...})` builds the declared schema from a mapping, like LangGraph.
        compiled._context_schema = context_schema
        compiled._builder_snapshot = self._builder_snapshot()
        compiled._builder_ref = self
        compiled._compile_options = dict(
            checkpointer=checkpointer,
            recursion_limit=recursion_limit,
            interrupt_before=interrupt_before,
            interrupt_after=interrupt_after,
            cache=cache,
            store=store,
            name=name,
            context_schema=context_schema,
            transformers=transformers,
            **kwargs,
        )
        self._builder_compiled = True
        return compiled

    def _builder_snapshot(self) -> dict[str, Any]:
        """Capture what `attach_*` needs to rebuild a compiled graph."""
        return {
            "schema": getattr(self, "_builder_schema", None),
            "input_schema": getattr(self, "_builder_input_schema", None),
            "output_schema": getattr(self, "_builder_output_schema", None),
            "private_schema": getattr(self, "_builder_private_schema", None),
            "nodes": dict(getattr(self, "_builder_nodes", {})),
            "node_order": list(getattr(self, "_node_order", ())),
            "raw_actions": dict(getattr(self, "_builder_raw_actions", {})),
            "edges": list(getattr(self, "_edge_order", ())),
            "branches": {
                source: dict(branch)
                for source, branch in getattr(self, "_builder_branches", {}).items()
            },
            "handlers": dict(getattr(self, "_builder_handlers", {})),
            "entry": getattr(self, "_builder_entry", None),
            "finish": getattr(self, "_builder_finish", None),
        }

    def _rebuild_with(
        self,
        snapshot: dict[str, Any],
        options: dict[str, Any],
        mutate: Any,
    ) -> "CompiledStateGraph":
        """Recompile a snapshot after `attach_*` mutated its declaration."""
        fresh = StateGraph(
            snapshot["schema"],
            input_schema=snapshot["input_schema"],
            output_schema=snapshot["output_schema"],
            private_schema=snapshot["private_schema"],
        )
        for name in snapshot["node_order"]:
            spec = snapshot["nodes"].get(name)
            if spec is None:
                continue
            action = snapshot["raw_actions"].get(name)
            if action is None:
                action = getattr(getattr(spec, "runnable", None), "action", spec.runnable)
            kwargs = {
                field: value
                for field, value in (
                    ("metadata", spec.metadata),
                    ("retry_policy", spec.retry_policy),
                    ("cache_policy", spec.cache_policy),
                    ("timeout", spec.timeout),
                    ("trace_policy", spec.trace_policy),
                )
                if value is not None
            }
            if spec.input_schema is not None and spec.input_schema != snapshot["schema"]:
                kwargs["input_schema"] = spec.input_schema
            if spec.defer:
                kwargs["defer"] = True
            fresh.add_node(name, action, **kwargs)
        for source, target, conditional in snapshot["edges"]:
            if not conditional and target is not None:
                fresh.add_edge(source, target)
        for source, branch in snapshot["branches"].items():
            fresh.add_conditional_edges(
                source, branch["path"], branch.get("path_map")
            )
        if snapshot["entry"] is not None:
            fresh.set_entry_point(snapshot["entry"])
        if snapshot["finish"] is not None:
            fresh.set_finish_point(snapshot["finish"])
        mutate(fresh)
        return fresh.compile(**options)


class _UnavailableAsyncStateGraph:
    """Stand-in base for a build without the PyO3 bridge.

    The class exists so the package still imports: only constructing an async graph fails, and it
    says which feature is missing instead of raising `AttributeError` from a module body.
    """

    def __new__(cls, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError(
            "this build has no `python-async` feature: AsyncStateGraph and the async API are "
            'unavailable; rebuild with --features "python python-async"'
        )


# `getattr` keeps the import working when the extension omits the class.
_AsyncStateGraphBase: Any = getattr(_native, "AsyncStateGraph", None) or _UnavailableAsyncStateGraph


class AsyncStateGraph(_AsyncStateGraphBase):  # type: ignore[misc]  # base is chosen at runtime
    """Async counterpart of :class:`StateGraph`."""

    def __new__(
        cls,
        state_schema: Any = None,
        input_schema: Any = None,
        output_schema: Any = None,
        private_schema: Any = None,
        managed_values: bool = False,
    ) -> "AsyncStateGraph":
        # The native constructor is `tp_new`, so normalisation has to happen here (before the
        # engine sees the schema); a subclass `__init__` would run too late.
        from ._schema import channel_names, normalize_schema

        # The async engine runs the same pregel core as the sync one, so the channel layers and the
        # managed values apply here as well.
        normalized = normalize_schema(state_schema)
        manages_values = managed_values or any(
            spec in ("remaining_steps", "is_last_step") for spec in normalized.values()
        )
        instance = super().__new__(
            cls,
            normalized,
            channel_names(input_schema),
            channel_names(output_schema),
            channel_names(private_schema),
            manages_values,
        )
        instance._builder_schema = state_schema
        instance._builder_outputs = channel_names(output_schema)
        return instance

    def add_node(  # type: ignore[override]  # wraps a plain duration in TimeoutPolicy
        self, name: Any, action: Any = None, **kwargs: Any
    ) -> Any:
        """Wrap plain durations in `TimeoutPolicy`, as LangGraph accepts both."""
        timeout = kwargs.get("timeout")
        if timeout is not None and not isinstance(timeout, _native.TimeoutPolicy):
            kwargs["timeout"] = _native.TimeoutPolicy(run_timeout=timeout)
        # The async builder takes the callable straight to the engine, so a generator node is
        # folded here as well; an async generator becomes a coroutine the engine can await.
        from ._generator import drive_generator

        action = drive_generator(action)
        return super().add_node(name, action, **kwargs)

    def add_edge(self, start_key: Any, end_key: Any) -> Any:
        if isinstance(start_key, (list, tuple)):
            return super().add_join_edge(list(start_key), end_key)
        return super().add_edge(start_key, end_key)

    def compile(  # type: ignore[override]  # keyword-only, same behaviour as the native method
        self,
        checkpointer: Any = None,
        *,
        recursion_limit: int | None = None,
        interrupt_before: Sequence[str] | None = None,
        interrupt_after: Sequence[str] | None = None,
        cache: Any = None,
        store: Any = None,
        name: str | None = None,
        context_schema: Any = None,
        transformers: Sequence[Any] | None = None,
        **kwargs: Any,
    ) -> "CompiledStateGraph":
        return CompiledStateGraph(
            _call_native_compile(
                super().compile,
                dict(
                    checkpointer=checkpointer,
                    recursion_limit=recursion_limit,
                    interrupt_before=interrupt_before,
                    interrupt_after=interrupt_after,
                    cache=cache,
                    store=store,
                    name=name,
                    context_schema=context_schema,
                    transformers=transformers,
                    **kwargs,
                ),
            )
        )


class _CompiledMeta(ABCMeta):
    """Forward class-level lookups (``hasattr(CompiledStateGraph, ...)``) to the native class."""

    def __getattr__(cls, name: str) -> Any:
        return getattr(_NATIVE_COMPILED, name)



def _normalize_supersteps(supersteps: Any) -> Any:
    """Accept LangGraph's `(values, as_node, task_id)` tuples as well as update dicts."""
    if not supersteps:
        return supersteps
    normalized = []
    for step in supersteps:
        entries = []
        for entry in step:
            if isinstance(entry, dict):
                entries.append(
                    (entry.get("values"), entry.get("as_node"), entry.get("task_id"))
                )
            else:
                entries.append(tuple(entry))
        normalized.append(entries)
    return normalized



_INJECTED_PARAMETERS = ("runtime", "config", "store", "writer")


def _injected_parameters(action: Any) -> list[str]:
    """Parameters LangGraph injects into a node by name (`runtime`, `config`, `store`, `writer`)."""
    if not callable(action) or inspect.isclass(action):
        return []
    if getattr(action, "_langgraph_injected_wrapped", False):
        return []
    try:
        parameters = inspect.signature(action).parameters
    except (TypeError, ValueError):
        return []
    return [
        name
        for name in _INJECTED_PARAMETERS
        if name in parameters
        and parameters[name].kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    ]


def _with_runtime(action: Any) -> Any:
    """Wrap a node that declares LangGraph's injected parameters.

    The engine always calls nodes with the state, so the wrapper supplies the requested keywords
    from the running task's context (`runtime`, `config`, `store`, `writer`).
    """
    injected = _injected_parameters(action)
    if not injected:
        return action

    def injected_values() -> dict[str, Any]:
        values: dict[str, Any] = {}
        if "runtime" in injected:
            values["runtime"] = _current_runtime()
        if "config" in injected:
            values["config"] = _native.get_config()
        if "store" in injected:
            store = _native.get_store()
            if store is None:
                values["store"] = None
            else:
                from ..store.base import BaseStore

                if isinstance(store, BaseStore):
                    values["store"] = store
                else:
                    from ..runtime import _StoreBridge

                    values["store"] = _StoreBridge(store)
        if "writer" in injected:
            values["writer"] = _native.get_stream_writer()
        return values

    if inspect.iscoroutinefunction(action):

        async def wrapper(  # type: ignore[misc]  # the sync twin below shares the name
            state: Any, *args: Any, **kwargs: Any
        ) -> Any:
            for key, value in injected_values().items():
                kwargs.setdefault(key, value)
            return await action(state, *args, **kwargs)

    else:

        def wrapper(  # type: ignore[misc]  # the async twin above shares the name
            state: Any, *args: Any, **kwargs: Any
        ) -> Any:
            for key, value in injected_values().items():
                kwargs.setdefault(key, value)
            return action(state, *args, **kwargs)

    wrapper._langgraph_injected_wrapped = True  # type: ignore[attr-defined]
    wrapper.__name__ = getattr(action, "__name__", "node")
    wrapper.__doc__ = getattr(action, "__doc__", None)
    return wrapper


def _current_runtime() -> Any:
    """Build the `Runtime` handed to a node, from the running task's context."""
    from ..runtime import Runtime

    try:
        context = _native.current_context()
    except Exception:  # pragma: no cover - no active run
        context = None
    try:
        store = _native.get_store()
    except Exception:  # pragma: no cover - no store configured
        store = None

    try:
        writer = _native.get_stream_writer()
    except Exception:  # pragma: no cover - no stream writer
        writer = None
    from ..runtime import _StoreBridge, ExecutionInfo, _native_heartbeat

    if store is None:
        bridged = None
    else:
        from ..store.base import BaseStore

        bridged = store if isinstance(store, BaseStore) else _StoreBridge(store)
    try:
        execution_info = ExecutionInfo(
            checkpoint_ns=_native.current_checkpoint_ns(),
            task_id=_native.current_task_id(),  # type: ignore[attr-defined]
            thread_id=_native.current_thread_id(),
            node_attempt=_native.current_attempt(),  # type: ignore[attr-defined]
            node_first_attempt_time=_native.current_first_attempt_time(),  # type: ignore[attr-defined]
        )
    except Exception:  # pragma: no cover - no active task
        execution_info = None
    return Runtime(
        context=context,
        store=bridged,
        stream_writer=writer,
        heartbeat=_native_heartbeat,
        execution_info=execution_info,
        namespace=_native.current_namespace(),
    )


def _call_native_compile(target: Any, values: dict[str, Any]) -> Any:
    """Forward only the keywords the native `compile` accepts, skipping the ones left unset.

    The sync and async builders do not take the same keyword set (`context_schema` is a sync-builder
    feature), so the shim filters instead of assuming one signature.
    """
    try:
        accepted = set(inspect.signature(target).parameters)
    except (TypeError, ValueError):  # pragma: no cover - a C function without a signature
        accepted = set(values)
    call = {key: value for key, value in values.items() if key in accepted and value is not None}
    return target(**call)


def _coerce_message_writes(action: Any, keys: list[str]) -> Any:
    """Convert message-like writes on `keys` into message objects, as LangGraph does.

    LangGraph's `add_messages` reducer coerces both sides, so `("user", "hi")` and
    `{"role": "user", "content": "hi"}` reach the channel as messages. The native `messages` channel
    stores JSON, where a tuple would arrive as a plain list, so the conversion happens at the write
    boundary instead. A `Command` keeps its payload: it carries its own semantics.
    """
    if not keys:
        return action
    try:
        from langchain_core.messages import BaseMessage, convert_to_messages
    except Exception:  # pragma: no cover - langchain-core is optional
        return action

    def as_messages(value: Any) -> Any:
        if isinstance(value, BaseMessage):
            return value
        items = list(value) if isinstance(value, (list, tuple)) else [value]
        converted: list[Any] = []
        for item in items:
            try:
                converted.extend(convert_to_messages([item]))
            except Exception:
                # Keep values langchain-core cannot read; `add_messages` handles them by id.
                converted.append(item)
        return converted

    def convert_update(update: Any) -> Any:
        if not isinstance(update, dict):
            return update
        converted = dict(update)
        for key in keys:
            if key in converted:
                converted[key] = as_messages(converted[key])
        return converted

    def convert_result(result: Any) -> Any:
        if isinstance(result, dict):
            return convert_update(result)
        if isinstance(result, (list, tuple)):
            return [convert_result(item) for item in result]
        return result

    if inspect.iscoroutinefunction(action):

        async def wrapper(  # type: ignore[misc]  # the sync twin below shares the name
            state: Any, *args: Any, **kwargs: Any
        ) -> Any:
            return convert_result(await action(state, *args, **kwargs))

    else:

        def wrapper(  # type: ignore[misc]  # the async twin above shares the name
            state: Any, *args: Any, **kwargs: Any
        ) -> Any:
            return convert_result(action(state, *args, **kwargs))

    wrapper.__name__ = getattr(action, "__name__", "node")
    wrapper.__doc__ = getattr(action, "__doc__", None)
    return wrapper


def _drawable_description(graph: Any) -> dict[str, Any]:
    drawable = graph.get_graph()
    return drawable.to_dict() if hasattr(drawable, "to_dict") else drawable


def _flatten_subgraphs(
    description: dict[str, Any],
    subgraphs: dict[str, Any],
    prefix: str = "",
    depth: int | None = None,
) -> tuple[list[Any], list[Any], list[Any]]:
    """Expand compiled subgraphs into the parent description (LangGraph's `xray`)."""
    nodes: list[Any] = []
    edges: list[Any] = []
    conditionals: list[Any] = []
    for item in description.get("nodes", ()):
        node_id = item["id"]
        if node_id in subgraphs:
            continue
        expanded = dict(item, id=prefix + node_id)
        if prefix:
            expanded["name"] = item.get("name") or node_id
        nodes.append(expanded)

    entries: dict[str, list[str]] = {}
    exits: dict[str, list[str]] = {}
    for name, child in subgraphs.items():
        child_description = _drawable_description(child)
        child_subgraphs = {}
        getter = getattr(child, "get_subgraphs", None)
        if getter is not None:
            try:
                child_subgraphs = dict(getter())
            except Exception:  # pragma: no cover - defensive
                child_subgraphs = {}
        child_prefix = prefix + name + ":"
        if depth is not None and depth <= 1:
            child_subgraphs = {}
        child_nodes, child_edges, child_conditionals = _flatten_subgraphs(
            child_description,
            child_subgraphs,
            child_prefix,
            None if depth is None else depth - 1,
        )
        child_start = child_prefix + "__start__"
        child_end = child_prefix + "__end__"
        entries[name] = [
            item["target"] for item in child_edges if item["source"] == child_start
        ]
        entries[name].extend(
            item["target"]
            for item in child_conditionals
            if item["source"] == child_start and item.get("target")
        )
        exits[name] = [
            item["source"] for item in child_edges if item["target"] == child_end
        ]
        exits[name].extend(
            item["source"]
            for item in child_conditionals
            if item.get("target") == child_end
        )
        # A single entry/exit is inlined; multiple ones keep the pseudo boundaries.
        keep_start = len(entries[name]) > 1
        keep_end = len(exits[name]) > 1

        def visible(node_id: Any) -> bool:
            if node_id == child_start and not keep_start:
                return False
            if node_id == child_end and not keep_end:
                return False
            return True

        nodes.extend(item for item in child_nodes if visible(item["id"]))
        edges.extend(
            item
            for item in child_edges
            if visible(item["source"]) and visible(item["target"])
        )
        conditionals.extend(
            item
            for item in child_conditionals
            if visible(item["source"])
            and not (item.get("target") is not None and not visible(item["target"]))
        )

    def entry_targets(name: str) -> list[str]:
        values = entries.get(name) or []
        if len(values) > 1:
            return [prefix + name + ":__start__"]
        return values

    def exit_sources(name: str) -> list[str]:
        values = exits.get(name) or []
        if len(values) > 1:
            return [prefix + name + ":__end__"]
        return values

    for item in description.get("edges", ()):
        source, target = item["source"], item["target"]
        if target in entries:
            for entry in entry_targets(target):
                edges.append(dict(item, source=prefix + source, target=entry))
        elif source in exits:
            for exit_node in exit_sources(source):
                edges.append(dict(item, source=exit_node, target=prefix + target))
        elif source in subgraphs or target in subgraphs:
            continue
        else:
            edges.append(dict(item, source=prefix + source, target=prefix + target))

    for item in description.get("conditional_edges", ()):
        source, target = item["source"], item.get("target")
        if target is not None and target in entries:
            for entry in entry_targets(target):
                conditionals.append(dict(item, source=prefix + source, target=entry))
        elif source in exits:
            if target is None:
                conditionals.append(dict(item, source=prefix + source, target=None))
            else:
                for exit_node in exit_sources(source):
                    conditionals.append(
                        dict(item, source=exit_node, target=prefix + target)
                    )
        elif target is not None and (source in subgraphs or target in subgraphs):
            continue
        else:
            conditionals.append(
                dict(
                    item,
                    source=prefix + source,
                    target=None if target is None else prefix + target,
                )
            )
    return nodes, edges, conditionals


def _state_snapshot(raw: Any, requested: Any = None) -> Any:
    """Turn the engine's snapshot dict into LangGraph's `StateSnapshot` named tuple."""
    if raw is None:
        return None
    from ..types import StateSnapshot

    snapshot = StateSnapshot.from_native(raw)
    if snapshot is None:
        return None
    if not snapshot.config and requested is not None:
        # LangGraph echoes the requested config for a thread with no checkpoints.
        configurable = {}
        if isinstance(requested, dict):
            configurable = dict(requested.get("configurable") or {})
        elif isinstance(requested, str):
            configurable = {"thread_id": requested}
        snapshot = snapshot._replace(config={"configurable": configurable})
    if snapshot.tasks:
        tasks = []
        for task in snapshot.tasks:
            state = getattr(task, "state", None)
            if isinstance(state, dict) and "values" in state:
                state = StateSnapshot.from_native(state)
                try:
                    task = task._replace(state=state)
                except AttributeError:
                    pass
            tasks.append(task)
        if tuple(tasks) != snapshot.tasks:
            snapshot = snapshot._replace(tasks=tuple(tasks))
    return snapshot


from ..pregel import Pregel as _Pregel


def _coerce_messages_input(input: Any, keys: list[str]) -> Any:
    """Normalise message inputs the way LangGraph does.

    LangGraph accepts a bare message, a list of messages, and `(role, content)` tuples; the engine
    only understands the list-of-messages form, so the other shapes are wrapped or converted here.
    """
    if not keys or not isinstance(input, dict):
        return input
    # The legacy escape hatch (`_set_messages_objects(False)`) keeps the plain dict form.
    try:
        from .._compat import NATIVE as _NATIVE

        if getattr(_NATIVE, "messages_as_objects", lambda: True)() is False:
            return input
    except Exception:  # pragma: no cover - defensive
        pass
    try:
        from langchain_core.messages import BaseMessage, convert_to_messages
    except Exception:  # pragma: no cover - langchain_core is optional
        return input
    out = dict(input)
    for key in keys:
        value = out.get(key)
        if value is None:
            continue
        if isinstance(value, BaseMessage):
            out[key] = [value]
            continue
        if isinstance(value, (list, tuple)) and value and not isinstance(value, BaseMessage):
            if all(
                isinstance(item, BaseMessage)
                or isinstance(item, dict)
                or (isinstance(item, (list, tuple)) and len(item) == 2)
                for item in value
            ):
                try:
                    out[key] = convert_to_messages(list(value))
                except Exception:  # pragma: no cover - leave the value untouched
                    pass
    return out


def _new_run_control() -> Any:
    """A native `RunControl`, so a cancelled await can abort the run."""
    try:
        from .._compat import NATIVE

        return NATIVE.RunControl()
    except Exception:  # pragma: no cover - older builds
        return None


def _stream_thread(config: Any, thread_id: Any) -> Any:
    """The thread a stream call targets, from either keyword or config dict."""
    if isinstance(thread_id, str):
        return thread_id
    if isinstance(config, dict):
        configurable = config.get("configurable") or {}
        value = configurable.get("thread_id")
        if value is not None:
            return value
    return None


def _require_thread(thread: Any, config: Any) -> None:
    """LangGraph raises when a checkpointered run has no thread (or checkpoint)."""
    if thread is not None:
        return
    configurable = config.get("configurable") or {} if isinstance(config, dict) else {}
    if configurable.get("checkpoint_ns") or configurable.get("checkpoint_id"):
        return
    raise ValueError(
        "Checkpointer requires one or more of the following 'configurable' keys: "
        "thread_id, checkpoint_ns, checkpoint_id"
    )


def _is_namespaced(part: Any) -> bool:
    """Whether a stream part already carries its namespace (`((ns, ...), payload)`)."""
    return (
        isinstance(part, tuple)
        and len(part) == 2
        and isinstance(part[0], tuple)
    )


def _strip_v2_metadata_part(chunk: Any) -> Any:
    """Drop this extension's extra v2 bookkeeping fields, matching LangGraph's part shapes."""
    if isinstance(chunk, tuple) and len(chunk) == 2 and isinstance(chunk[1], dict):
        stripped = _strip_v2_metadata_part(chunk[1])
        return chunk if stripped is chunk[1] else (chunk[0], stripped)
    if (
        isinstance(chunk, dict)
        and chunk.get("type") == "updates"
        and ("step" in chunk or "task_id" in chunk)
    ):
        return {key: value for key, value in chunk.items() if key not in ("step", "task_id")}
    return chunk


def _strip_v2_metadata(chunks: Any) -> "_StrippedStream":
    return _StrippedStream(chunks)


def _wrap_mode(chunks: Any, mode: str) -> "_StrippedStream":
    """Prefix each chunk with its mode, the shape `stream_mode=[mode]` reports."""
    return _StrippedStream(chunks, transform=lambda chunk: (mode, chunk))


class _StrippedStream:
    """Lazily transforms chunks, retaining them like `_LiveIterator` does."""

    def __init__(self, chunks: Any, transform: Any = _strip_v2_metadata_part) -> None:
        self._source = chunks
        self._transform = transform
        self._chunks: list[Any] = []
        self._cursor = 0
        self._done = False

    def __iter__(self) -> "_StrippedStream":
        self._cursor = 0
        return self

    def __next__(self) -> Any:
        while self._cursor >= len(self._chunks):
            if self._done:
                raise StopIteration
            try:
                chunk = next(self._source)
            except StopIteration:
                self._done = True
                raise
            self._chunks.append(self._transform(chunk))
        chunk = self._chunks[self._cursor]
        self._cursor += 1
        return chunk

    def __len__(self) -> int:
        cursor, done = self._cursor, self._done
        try:
            for _ in self:
                pass
            return len(self._chunks)
        finally:
            # `list(obj)` asks for a length hint *after* taking the iterator; draining must not
            # leave that iterator exhausted.
            self._cursor, self._done = cursor, done

    def __getitem__(self, index: Any) -> Any:
        cursor, done = self._cursor, self._done
        try:
            for _ in self:
                pass
            return self._chunks[index]
        finally:
            self._cursor, self._done = cursor, done

    def close(self) -> None:
        self._done = True
        close = getattr(self._source, "close", None)
        if close is not None:
            close()


class _LiveIterator:
    """Iterator over the native live stream (LangGraph's `stream()` shape).

    Chunks are retained so a second iteration replays them (a convenience over LangGraph's
    single-pass generator) and indexing/length keep working.
    """

    def __init__(
        self,
        live: Any,
        on_finish: Any = None,
        wrap_namespaces: bool = False,
        control: Any = None,
    ) -> None:
        self._live = live
        self._control = control
        self._on_finish = on_finish
        # `subgraphs=True` reports every chunk as `(namespace, payload)`; the engine already wraps
        # subgraph chunks, so parent ones get the empty namespace here.
        self._wrap_namespaces = wrap_namespaces
        self._chunks: list[Any] = []
        self._cursor = 0
        self._done = False

    def _pump(self) -> bool:
        if self._done:
            return False
        while True:
            try:
                part = self._live.poll()
            except StopIteration:
                self._finish()
                return False
            except RuntimeError as error:
                # The live worker reports failures as messages; a drain must keep its type (and the
                # reason, which `GraphDrained` formats itself) so `except GraphDrained` works here.
                reason = getattr(self._control, "drain_reason", None)
                if reason:
                    from ..errors import GraphDrained

                    raise GraphDrained(reason) from None
                raise
            if part is not None:
                if self._wrap_namespaces and not _is_namespaced(part):
                    part = ((), part)
                # LangGraph attaches a pause to the superstep's value chunk; the live path reports
                # it separately, so fold it back into the previous chunk.
                if (
                    isinstance(part, dict)
                    and set(part) == {"__interrupt__"}
                    and self._chunks
                    and isinstance(self._chunks[-1], dict)
                    and "__interrupt__" not in self._chunks[-1]
                ):
                    self._chunks[-1] = {**self._chunks[-1], "__interrupt__": part["__interrupt__"]}
                    return True
                self._chunks.append(part)
                return True
            time.sleep(0.0005)

    def _finish(self) -> None:
        if self._done:
            return
        self._done = True
        if self._on_finish is not None:
            callback, self._on_finish = self._on_finish, None
            callback()

    def __iter__(self) -> "_LiveIterator":
        self._cursor = 0
        return self

    def __next__(self) -> Any:
        while self._cursor >= len(self._chunks):
            if not self._pump():
                raise StopIteration
        chunk = self._chunks[self._cursor]
        self._cursor += 1
        return chunk

    def close(self) -> None:
        """Stop iterating and ask the run to stop at its next superstep boundary.

        The engine cannot be interrupted mid-node (the node runs on a worker thread), so the
        request is cooperative: completed supersteps are kept and no further work is scheduled.
        """
        self._done = True
        control = self._control
        if control is not None:
            try:
                control.request_drain("stream closed")
            except Exception:  # pragma: no cover - the run may already have finished
                pass

    def _materialize(self) -> None:
        while self._pump():
            pass

    def __getitem__(self, index: Any) -> Any:
        self._materialize()
        return self._chunks[index]

    def __len__(self) -> int:
        self._materialize()
        return len(self._chunks)

    def __bool__(self) -> bool:
        self._materialize()
        return bool(self._chunks)


class CompiledStateGraph(Runnable, metaclass=_CompiledMeta):
    """The compiled graph, exposing LangGraph's ``Runnable`` API.

    LangGraph's compiled graph is a ``Runnable``; the extension's engine lives in Rust, so this
    facade forwards the run methods to the native object while inheriting the ``Runnable`` helpers
    (``bind``, ``with_config``, ``pipe``, ``map``, ``as_tool``, ``batch_as_completed``,
    ``astream_log`` and the schema introspection helpers).
    """

    def __init__(
        self,
        inner: Any,
        *,
        schema_class: Any = None,
        output_names: list[str] | None = None,
        error_handlers: dict[str, Any] | None = None,
        edge_order: list[Any] | None = None,
        messages_keys: list[str] | None = None,
        root_state: bool = False,
        child_facades: dict[str, Any] | None = None,
        node_names: list[str] | None = None,
        input_schema: Any = None,
        output_schema: Any = None,
        node_specs: dict[str, Any] | None = None,
    ) -> None:
        self._inner = inner
        self._builder_snapshot: dict[str, Any] | None = None
        self._builder_ref: Any = None
        self._compile_options: dict[str, Any] | None = None
        self._child_facades = dict(child_facades or {})
        self._node_names = list(node_names or ())
        self._node_specs = dict(node_specs or {})
        self._input_schema = input_schema
        self._output_schema = output_schema
        # `StateGraph(dict)`: the state is one `__root__` channel (LangGraph's root schema).
        self._root_state = bool(root_state)
        self._schema_class = schema_class
        from ._state_model import is_model_schema

        # Dataclass/Pydantic schemas: inputs are instances and nodes see instances (wrapped at
        # `add_node`); every run entry point coerces an instance into channel writes here.
        self._state_model = schema_class if is_model_schema(schema_class) else None
        self._output_names = output_names
        self._error_handlers = dict(error_handlers or {})
        # Declaration order of the builder's edges, used by `get_graph()`.
        self._edge_order = list(edge_order or [])
        # Channels that hold chat messages; inputs are coerced like LangGraph's.
        self._messages_keys = list(messages_keys or [])
        # Set by `StateGraph.compile`; LangGraph carries the declared context schema here.
        self._context_schema: Any = None
        # The same graph compiled for the async runtime (LangGraph has one object with both APIs).
        self._async_graph = getattr(inner, "_async_inner", None)

    # -- LangGraph introspection surface -----------------------------------------------------
    def attach_node(self, key: str, node: Any) -> None:
        """Attach a node to an already compiled graph by recompiling its declaration."""
        if node is None:
            raise ValueError("attach_node requires a StateNodeSpec")
        action = getattr(getattr(node, "runnable", None), "action", node.runnable)

        def mutate(graph: Any) -> None:
            kwargs = {
                field: value
                for field, value in (
                    ("metadata", node.metadata),
                    ("retry_policy", node.retry_policy),
                    ("cache_policy", node.cache_policy),
                    ("timeout", node.timeout),
                    ("trace_policy", node.trace_policy),
                )
                if value is not None
            }
            if node.input_schema is not None:
                kwargs["input_schema"] = node.input_schema
            if node.defer:
                kwargs["defer"] = True
            graph.add_node(key, action, **kwargs)

        self._attach(mutate)

    def attach_edge(self, starts: Any, end: str) -> None:
        self._attach(lambda graph: graph.add_edge(starts, end))

    def attach_branch(self, start: str, name: str, branch: Any, *, with_reader: bool = True) -> None:
        del name, with_reader
        path = getattr(branch, "path", branch)
        path_map = getattr(branch, "path_map", None)
        self._attach(lambda graph: graph.add_conditional_edges(start, path, path_map))

    def _attach(self, mutate: Any) -> None:
        snapshot = getattr(self, "_builder_snapshot", None)
        builder = getattr(self, "_builder_ref", None)
        options = getattr(self, "_compile_options", None)
        if snapshot is None or builder is None or options is None:
            raise RuntimeError("this compiled graph was not built by StateGraph.compile()")
        rebuilt = builder._rebuild_with(snapshot, options, mutate)
        self.__dict__.update(rebuilt.__dict__)

    @property
    def input_channels(self) -> str:
        """LangGraph's single entry channel."""
        return "__start__"

    def _channel_names(self) -> list[str]:
        return sorted(getattr(self._inner, "channels", {}) or {})

    @property
    def output_channels(self) -> list[str]:
        return list(self._output_names) if self._output_names else self._channel_names()

    @property
    def nodes(self) -> dict[str, Any]:
        """LangGraph's `nodes`: `__start__` plus one `PregelNode` per node."""
        nodes: dict[str, Any] = {"__start__": PregelNode()}
        for name in self._node_names or list(self._node_specs):
            spec = self._node_specs.get(name)
            nodes[name] = PregelNode(
                bound=getattr(getattr(spec, "runnable", None), "action", None),
                metadata=getattr(spec, "metadata", None),
                tags=getattr(spec, "metadata", None),
                retry_policy=getattr(spec, "retry_policy", None),
                cache_policy=getattr(spec, "cache_policy", None),
                timeout=getattr(spec, "timeout", None),
                is_error_handler=getattr(spec, "is_error_handler", False),
                node=name,
            )
        return nodes

    @property
    def channels(self) -> dict[str, Any]:
        """LangGraph's channel map, including the engine's internal channels."""
        from ..channels import EphemeralValue, Topic
        from ._schema import channel_objects

        channels = (
            channel_objects(self._schema_class)
            if self._schema_class is not None
            else {}
        )
        channels.setdefault("__start__", EphemeralValue())
        channels.setdefault("__pregel_tasks", Topic(list, accumulate=True))
        for name in self._node_names:
            channels.setdefault(f"branch:to:{name}", EphemeralValue())
        return channels

    @property
    def stream_channels(self) -> list[str]:
        return self.output_channels

    @property
    def stream_channels_list(self) -> list[str]:
        return self.stream_channels

    @property
    def stream_channels_asis(self) -> list[str]:
        return self.stream_channels

    @property
    def node_error_handler_map(self) -> dict[str, Any]:
        return dict(self._error_handlers)

    @property
    def schema_to_mapper(self) -> dict[Any, Any]:
        """LangGraph maps each schema class to its output mapper; the extension maps to `None`."""
        return {} if self._schema_class is None else {self._schema_class: None}

    def _repr_mimebundle_(self, **kwargs: Any) -> dict[str, Any]:
        """Render the graph in notebooks (PNG, as LangGraph does)."""
        bundle: dict[str, Any] = {"text/plain": repr(self)}
        try:
            png = self._inner.draw_png()
        except Exception:  # pragma: no cover - graphviz is optional
            return bundle
        if png:
            bundle["image/png"] = png
        return bundle

    # -- Runnable plumbing ------------------------------------------------------------------
    def __getattr__(self, name: str) -> Any:
        # Everything the facade does not define (resume, stream_live, get_subgraphs, ...) is
        # answered by the native graph.
        if name == "_inner":
            raise AttributeError(name)
        return getattr(self._inner, name)

    def __dir__(self) -> list[str]:
        # `dir()` should list the forwarded native methods too, so the object introspects like
        # LangGraph's compiled graph.
        return sorted(set(object.__dir__(self)) | set(dir(self._inner)))

    def __repr__(self) -> str:
        return f"CompiledStateGraph({self.get_name()!r})"

    def get_name(self, suffix: str | None = None, *, name: str | None = None) -> str:
        base = name or self._inner._graph_name() or "LangGraph"
        return f"{base}{suffix}" if suffix else base

    @property
    def name(self) -> str:  # type: ignore[override]  # read-only on the native graph
        return self.get_name()

    def _schema_model(self, title: str, schema: Any, root: bool = False) -> Any:
        """Build the pydantic schema class LangGraph exposes for input/output/config."""
        cache = self.__dict__.setdefault("_schema_models", {})
        if title in cache:
            return cache[title]
        model: Any = {}
        if schema is not None:
            try:
                import typing

                from pydantic import RootModel, create_model

                if root:
                    model = type(title, (RootModel[schema],), {})
                else:
                    hints = typing.get_type_hints(schema, include_extras=False)
                    # LangGraph's output schema makes every field optional with a `None` default.
                    fields = {name: (annotation, None) for name, annotation in hints.items()}
                    model = create_model(title, **fields)  # type: ignore[call-overload]
            except Exception:  # pragma: no cover - unusual schema objects
                model = {}
        cache[title] = model
        return model

    @property
    def input_schema(self) -> Any:  # type: ignore[override]  # writeable on Runnable
        schema = self._input_schema or self._schema_class
        return self._schema_model("LangGraphInput", schema, root=True)

    @property
    def output_schema(self) -> Any:  # type: ignore[override]  # writeable on Runnable
        schema = self._output_schema or self._schema_class
        return self._schema_model("LangGraphOutput", schema)

    def get_input_schema(self, config: Any = None) -> Any:
        """Pydantic input model built from the declared input/state schema."""
        schema = self.input_schema
        if isinstance(schema, type):
            return schema
        return super().get_input_schema(config)

    def get_output_schema(self, config: Any = None) -> Any:
        """Pydantic output model built from the declared output/state schema."""
        schema = self.output_schema
        if isinstance(schema, type):
            return schema
        return super().get_output_schema(config)

    def _declared_schema_json(self, schema: Any, name: str) -> Any:
        if schema is None:
            return {}
        try:
            import typing

            from pydantic import BaseModel, TypeAdapter

            if isinstance(schema, type) and issubclass(schema, BaseModel):
                return schema.model_json_schema()
            if typing.is_typeddict(schema):
                return TypeAdapter(schema).json_schema()
            data = TypeAdapter(schema).json_schema()
            data["title"] = name
            if schema is dict:
                data.setdefault("default", None)
            return data
        except Exception:  # pragma: no cover - unusual schema objects
            return {}

    def get_input_jsonschema(self, config: Any = None) -> Any:
        return self._declared_schema_json(
            self._input_schema or self._schema_class, "LangGraphInput"
        )

    def get_output_jsonschema(self, config: Any = None) -> Any:
        return self._declared_schema_json(
            self._output_schema or self._schema_class, "LangGraphOutput"
        )

    def config_schema(self, *args: Any, **kwargs: Any) -> Any:
        """LangGraph's deprecated config schema model."""
        try:
            from pydantic import create_model

            return self._schema_model("LangGraphConfig", None) or create_model(
                "LangGraphConfig"
            )
        except Exception:  # pragma: no cover - pydantic always ships with langchain-core
            return {}

    def get_state(self, thread_id: Any = None, checkpoint_ns: Any = None, subgraphs: bool = False, config: Any = None) -> Any:
        """LangGraph's `get_state`, returning a `StateSnapshot` named tuple."""
        if checkpoint_ns is None:
            source = thread_id if isinstance(thread_id, dict) else config
            if isinstance(source, dict):
                configurable = source.get("configurable") or {}
                if isinstance(configurable, dict):
                    checkpoint_ns = configurable.get("checkpoint_ns")
        snapshot = _state_snapshot(
            self._inner.get_state(
                thread_id, checkpoint_ns=checkpoint_ns, subgraphs=subgraphs
            ),
            thread_id if config is None else config,
        )
        if self._root_state:
            from ._root import unwrap_values

            snapshot = snapshot._replace(values=unwrap_values(snapshot.values))
        return snapshot

    def get_state_history(self, thread_id: Any, before: Any = None, limit: Any = None, checkpoint_ns: Any = None, filter: Any = None) -> Any:
        """LangGraph's `get_state_history`, newest first.

        LangGraph 1.2 returns a generator, so the shim yields the rows lazily as well.
        """
        snapshots = None
        if isinstance(thread_id, dict) and before is None:
            configurable = thread_id.get("configurable") or {}
            if isinstance(configurable, dict) and configurable.get("checkpoint_id"):
                # A config addressed at one checkpoint yields that entry only, like LangGraph's
                # checkpointer.list(config).
                snapshots = [self.get_state(thread_id)]
        if snapshots is None:
            try:
                entries = self._inner.get_state_history(
                    thread_id, before=before, limit=limit, checkpoint_ns=checkpoint_ns, filter=filter
                )
            except TypeError:
                # Async graphs have no server-side filter; apply it here.
                entries = self._inner.get_state_history(
                    thread_id, before=before, limit=limit, checkpoint_ns=checkpoint_ns
                )
            snapshots = [_state_snapshot(entry) for entry in entries]
        if self._root_state and snapshots:
            from ._root import unwrap_values

            snapshots = [
                snapshot._replace(values=unwrap_values(snapshot.values))
                for snapshot in snapshots
            ]
        if filter:
            wanted = dict(filter)
            snapshots = [
                snapshot
                for snapshot in snapshots
                if all(
                    (snapshot.metadata or {}).get(key) == value
                    for key, value in wanted.items()
                )
            ]
        yield from snapshots

    async def aget_state(
        self,
        thread_id: Any = None,
        checkpoint_ns: Any = None,
        subgraphs: bool = False,
        config: Any = None,
    ) -> Any:
        if getattr(self._inner, "_native_async", False):
            return _state_snapshot(
                await self._inner.aget_state(
                    thread_id, checkpoint_ns=checkpoint_ns, subgraphs=subgraphs
                )
            )
        return await asyncio.to_thread(
            self._inner.get_state,
            thread_id,
            checkpoint_ns=checkpoint_ns,
            subgraphs=subgraphs,
            config=config,
        )

    async def aget_state_history(
        self,
        thread_id: Any,
        before: Any = None,
        limit: Any = None,
        checkpoint_ns: Any = None,
        filter: Any = None,
    ) -> Any:
        """Async generator over the history, matching LangGraph's async iterator shape."""
        if getattr(self._inner, "_native_async", False):
            entries = await self._inner.aget_state_history(
                thread_id, before=before, limit=limit, checkpoint_ns=checkpoint_ns, filter=filter
            )
        else:
            entries = await asyncio.to_thread(
                lambda: list(
                    self._inner.get_state_history(
                        thread_id,
                        before=before,
                        limit=limit,
                        checkpoint_ns=checkpoint_ns,
                        filter=filter,
                    )
                )
            )
        for entry in entries:
            yield entry

    def update_state(
        self,
        thread_id: Any,
        values: Any,
        as_node: Any = None,
        task_id: Any = None,
    ) -> Any:
        """Write values to a thread, returning the new checkpoint's config (LangGraph shape)."""
        values = self._coerce_state_input(values)
        if self._root_state:
            from ._root import wrap_values

            values = wrap_values(values)
        snapshot = self._inner.update_state(
            thread_id, values, as_node=as_node, task_id=task_id
        )
        return getattr(snapshot, "config", snapshot)

    async def aupdate_state(
        self,
        thread_id: Any,
        values: Any,
        as_node: Any = None,
        task_id: Any = None,
    ) -> Any:
        values = self._coerce_state_input(values)
        if getattr(self._inner, "_native_async", False):
            snapshot = await self._inner.aupdate_state(
                thread_id, values, as_node=as_node, task_id=task_id
            )
        else:
            snapshot = await asyncio.to_thread(
                self._inner.update_state, thread_id, values, as_node=as_node, task_id=task_id
            )
        return getattr(snapshot, "config", snapshot)

    def bulk_update_state(
        self, config: Any = None, supersteps: Any = None, *, thread_id: Any = None
    ) -> Any:
        """Apply several supersteps of updates, returning the new checkpoint's config."""
        snapshot = self._inner.bulk_update_state(
            config, _normalize_supersteps(supersteps), thread_id=thread_id
        )
        if isinstance(snapshot, (list, tuple)):
            return [getattr(item, "config", item) for item in snapshot]
        return getattr(snapshot, "config", snapshot)

    async def abulk_update_state(
        self, config: Any = None, supersteps: Any = None, *, thread_id: Any = None
    ) -> Any:
        normalized = _normalize_supersteps(supersteps)
        if getattr(self._inner, "_native_async", False):
            snapshot = await self._inner.abulk_update_state(
                config, normalized, thread_id=thread_id
            )
        else:
            snapshot = await asyncio.to_thread(
                self._inner.bulk_update_state, config, normalized, thread_id=thread_id
            )
        if isinstance(snapshot, (list, tuple)):
            return [getattr(item, "config", item) for item in snapshot]
        return getattr(snapshot, "config", snapshot)

    async def aclear_cache(self, nodes: Any = None) -> Any:
        if getattr(self._inner, "_native_async", False):
            return await self._inner.aclear_cache(nodes)
        return await asyncio.to_thread(self._inner.clear_cache, nodes)

    def get_context_jsonschema(self) -> Any:
        """LangGraph's context JSON Schema, derived in Python from the declared schema."""
        from .._compat import jsonschema_of

        raw = self._inner.get_context_jsonschema()
        return None if raw is None else jsonschema_of(raw)

    async def aget_graph(self, config: Any = None, *, xray: Any = False) -> Any:
        return self._inner.get_graph(config, xray=xray)

    @property
    def stream_mode(self) -> str:
        """Default stream mode of this graph (`updates`, as in LangGraph)."""
        return "updates"

    @property
    def config(self) -> Any:
        """Graph-level config defaults (LangGraph reports `None`)."""
        return None

    @property
    def trigger_to_nodes(self) -> dict[str, list[str]]:
        """Channels that trigger each node (LangGraph's telemetry view)."""
        mapping: dict[str, list[str]] = {"__start__": ["__start__"]}
        names = self._node_names
        if not names:
            names = [
                name
                for name in self._inner.trigger_to_nodes
                if name not in ("__start__", "__end__")
            ]
        for name in names:
            if name in ("__start__", "__end__"):
                continue
            mapping[f"branch:to:{name}"] = [name]
        return mapping

    def get_subgraphs(
        self, *, namespace: Any = None, recurse: bool = False
    ) -> Any:
        """Nested compiled graphs, with LangGraph's namespace/recurse semantics."""
        for name, facade in self._child_facades.items():
            if namespace is not None and namespace != name and not namespace.startswith(
                name + "|"
            ):
                continue
            if name == namespace:
                yield name, facade
                return
            if namespace is None:
                yield name, facade
            if recurse:
                child_namespace = (
                    None if namespace is None else namespace[len(name) + 1 :]
                )
                getter = getattr(facade, "get_subgraphs", None)
                if getter is not None:
                    for child_name, child in getter(
                        namespace=child_namespace, recurse=recurse
                    ):
                        yield f"{name}|{child_name}", child

    async def aget_subgraphs(
        self, *, namespace: Any = None, recurse: bool = False
    ) -> Any:
        """Async iterator over the nested compiled graphs."""
        for name, facade in self._child_facades.items():
            if namespace is not None and namespace != name and not namespace.startswith(
                name + "|"
            ):
                continue
            if name == namespace:
                yield name, facade
                return
            if namespace is None:
                yield name, facade
            if recurse:
                child_namespace = (
                    None if namespace is None else namespace[len(name) + 1 :]
                )
                getter = getattr(facade, "aget_subgraphs", None)
                if getter is not None:
                    async for child_name, child in getter(
                        namespace=child_namespace, recurse=recurse
                    ):
                        yield f"{name}|{child_name}", child

    def get_graph(self, config: Any = None, *, xray: Any = False) -> "Graph":
        """Return the renderable graph.

        LangGraph returns a `langchain_core.runnables.graph.Graph`; when langchain-core is
        installed the native description is rebuilt into one so `nodes`, `edges` and the drawing
        helpers behave exactly as they do there. Without it the native graph object is returned.
        """
        native = self._inner.get_graph(config, xray=bool(xray))
        if _LcGraph is None:  # pragma: no cover - langchain-core is optional
            return native  # type: ignore[return-value]  # the native graph, same helpers
        description = native.to_dict()
        if xray:
            depth = None if xray is True else int(xray)
            try:
                subgraphs = dict(self._inner.get_subgraphs())
            except Exception:  # pragma: no cover - defensive
                subgraphs = {}
            if subgraphs:
                flat_nodes, edges, conditionals = _flatten_subgraphs(
                    description, subgraphs, depth=depth
                )
                description = {
                    "nodes": flat_nodes,
                    "edges": edges,
                    "conditional_edges": conditionals,
                    "name": description.get("name"),
                }
        graph = Graph()
        graph._description = description
        nodes: dict[str, Any] = {}
        for item in description.get("nodes", ()):
            node_id = item["id"]
            node = _LcNode(
                id=node_id,
                name=item.get("name") or node_id,
                data=None,
                metadata=item.get("metadata"),
            )
            graph.nodes[node_id] = node
            nodes[node_id] = node
        declared: list[tuple[Any, Any, bool]] = []
        for item in description.get("edges", ()):
            declared.append((item["source"], item["target"], bool(item.get("conditional"))))
        for item in description.get("conditional_edges", ()):
            if item.get("target") is not None:
                declared.append((item["source"], item["target"], True))
        # LangGraph keeps the declaration order; reconstruct it from the builder's call history.
        order = getattr(self, "_edge_order", None) or []
        rank = {edge: index for index, edge in enumerate(order)}
        fallback = len(rank)
        decorated = [
            (rank.get(edge, fallback + position), position, edge)
            for position, edge in enumerate(declared)
        ]
        decorated.sort(key=lambda item: (item[0], item[1]))
        declared = [edge for _, _, edge in decorated]
        for source, target, conditional in declared:
            if source not in nodes or target not in nodes:
                continue
            graph.add_edge(nodes[source], nodes[target], data=None, conditional=conditional)
        # The raw description LangGraph derives `draw_mermaid()` / `to_json()` from.
        return graph

    # -- run methods ------------------------------------------------------------------------
    def _reject_resume_without_checkpointer(self, input: Any) -> None:
        """LangGraph refuses `Command(resume=...)` when the graph has no checkpointer."""
        try:
            from ..types import Command as _Command
        except Exception:  # pragma: no cover - types module always exists
            return
        if isinstance(input, _Command) and getattr(input, "resume", None) is not None:
            if not self._inner.has_checkpointer():
                raise RuntimeError("Cannot use Command(resume=...) without checkpointer")

    def _coerce_state_input(self, value: Any) -> Any:
        """Turn a dataclass/Pydantic state instance into channel writes (LangGraph does this in
        `map_input` through the schema's `__start__` channel)."""
        if self._state_model is None:
            return value
        from ._state_model import coerce_input

        return coerce_input(value, self._state_model)

    def invoke(self, input: Any, config: Any = None, *, durability: Any = None, **kwargs: Any) -> Any:
        self._reject_resume_without_checkpointer(input)
        input = self._coerce_state_input(input)
        input = _coerce_messages_input(input, getattr(self, "_messages_keys", []))
        call = _call_kwargs(config, durability, kwargs, _INVOKE_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
        if self._root_state:
            from ._root import wrap_input

            input = wrap_input(input)
        result = self._inner.invoke(input, **call)
        _dispatch_lifecycle(self._inner, config)
        if self._root_state:
            from ._root import unwrap_values

            return unwrap_values(result)
        return result

    async def ainvoke(self, input: Any, config: Any = None, *, durability: Any = None, **kwargs: Any) -> Any:
        input = self._coerce_state_input(input)
        if getattr(self._inner, "_native_async", False):
            call = _call_kwargs(config, durability, kwargs, _INVOKE_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
            result = await self._inner.ainvoke(input, **call)
            _dispatch_lifecycle(self._inner, config)
            return result
        # Python drives Rust: the synchronous call runs on a worker thread so the loop stays free.
        # A cancelled await aborts the run at the next superstep boundary instead of letting it
        # finish unattended (LangGraph stops immediately; a worker thread cannot be interrupted).
        control = kwargs.pop("control", None) or _new_run_control()
        future = asyncio.ensure_future(
            asyncio.to_thread(
                self.invoke, input, config, durability=durability, control=control, **kwargs
            )
        )
        try:
            return await future
        except asyncio.CancelledError:
            if control is not None:
                # LangGraph discards the in-flight superstep when a run is cancelled, so keep that
                # (parity) rather than draining. Callers that want a graceful stop call
                # `RunControl.request_drain(...)` before cancelling.
                control.abort()
            raise

    def stream(self, input: Any, config: Any = None, *, durability: Any = None, **kwargs: Any) -> Iterator[Any]:
        self._reject_resume_without_checkpointer(input)
        keep_v2_metadata = bool(kwargs.pop("_keep_v2_metadata", False))
        input = self._coerce_state_input(input)
        call = _call_kwargs(config, durability, kwargs, _STREAM_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
        v2 = call.get("version") == "v2"
        strip_v2 = v2 and not keep_v2_metadata
        # LangGraph yields each chunk as its superstep finishes. The engine already calls a sink per
        # superstep, so a single-mode, non-subgraph stream can be driven live instead of collected.
        # Multi-mode, subgraph and v2 streams keep the eager path, whose shapes are covered by tests.
        live_factory = getattr(self._inner, "stream_live", None)
        from ..types import Command as _Command

        modes = call.get("stream_mode")
        mode_list = modes if isinstance(modes, (list, tuple)) else ([modes] if modes else [])
        subgraphs = bool(call.get("subgraphs"))
        # `stream_mode=["updates"]` means the same run with `(mode, payload)` wrappers. The live path
        # can produce that wrapper itself, so the one-element list streams live too — except where the
        # engine already wraps chunks (`subgraphs`), where the root-state adapter owns the shape, and
        # for `tools`, which rehydrates payloads before wrapping.
        single_mode_list = isinstance(modes, (list, tuple)) and len(modes) == 1
        wrap_single_mode = (
            single_mode_list
            and not v2
            and not subgraphs
            and not self._root_state
            and "tools" not in mode_list
        )
        live_eligible = (
            live_factory is not None
            # A `Command` resume needs the resume plumbing, which only the eager path has.
            and not isinstance(input, _Command)
            # `debug`/`tasks`/`checkpoints` need the fuller event bookkeeping the eager conversion
            # provides; a one-element list is fine unless another condition took it away.
            and (not single_mode_list or wrap_single_mode)
            and not any(mode in ("debug", "tasks", "checkpoints") for mode in mode_list)
        )
        if live_eligible:
            thread = _stream_thread(config, call.get("thread_id"))
            if getattr(self._inner, "has_checkpointer", lambda: False)():
                _require_thread(thread, config)
            live_call = {
                key: value
                for key, value in call.items()
                if key in ("stream_mode", "context", "version", "subgraphs")
            }
            # Namespaced chunks need the `(namespace, payload)` wrapper on the live path too.
            live_call["wrap_subgraphs"] = subgraphs
            # `close()` on the returned iterator drains this control, so walking away from a
            # stream stops the run instead of letting it finish unattended.
            control = call.get("control") or _new_run_control()
            if control is not None:
                live_call["control"] = control
            if thread is not None:
                live_call["thread_id"] = thread
            if config is not None:
                live_call["config"] = config
            if self._root_state:
                from ._root import wrap_input

                input = wrap_input(input)
            assert live_factory is not None  # guarded by `live_eligible`
            try:
                live = live_factory(input, **live_call)
            except TypeError:
                live = None
            if live is not None and self._root_state:
                from ._root import map_chunks

                chunks = map_chunks(
                    _LiveIterator(
                        live,
                        lambda: _dispatch_lifecycle(self._inner, config),
                        control=control,
                    ),
                    modes,
                )
                return _strip_v2_metadata(chunks) if strip_v2 else chunks
            if live is not None:
                iterator = _LiveIterator(
                    live,
                    lambda: _dispatch_lifecycle(self._inner, config),
                    control=control,
                )
                # `tools` payloads need rehydration; every other mode keeps the iterator as-is.
                if "tools" in mode_list or modes == "tools":
                    from ._tool_events import map_chunks as _tool_chunks

                    chunks = _tool_chunks(iterator, modes)
                else:
                    chunks = iterator
                if wrap_single_mode:
                    # `stream_mode=["updates"]` yields `(mode, payload)`, and the engine emits the
                    # payload, so the wrapper is added here as each chunk arrives.
                    assert isinstance(modes, (list, tuple))
                    chunks = _wrap_mode(chunks, str(modes[0]))
                return _strip_v2_metadata(chunks) if strip_v2 else chunks
        if self._root_state:
            from ._root import wrap_input

            input = wrap_input(input)
        try:
            chunks = self._inner.stream(input, **call)
        except TypeError as error:
            # The synchronous engine has no live sink; the parts still stream, just not live.
            if "live_sink" not in call or "live_sink" not in str(error):
                raise
            call.pop("live_sink")
            chunks = self._inner.stream(input, **call)
        _dispatch_lifecycle(self._inner, config)
        if self._root_state:
            from ._root import map_chunks

            chunks = map_chunks(chunks, modes)
        if "tools" in mode_list or modes == "tools":
            from ._tool_events import map_chunks as _tool_chunks

            chunks = _tool_chunks(chunks, modes)
        return _strip_v2_metadata(chunks) if strip_v2 else chunks

    async def astream(
        self, input: Any, config: Any = None, *, durability: Any = None, **kwargs: Any
    ) -> AsyncIterator[Any]:
        keep_v2_metadata = bool(kwargs.pop("_keep_v2_metadata", False))
        input = self._coerce_state_input(input)
        if getattr(self._inner, "_native_async", False):
            call = _call_kwargs(config, durability, kwargs, _STREAM_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
            strip_v2 = call.get("version") == "v2" and not keep_v2_metadata
            try:
                stream = self._inner.astream(input, **call)
            except TypeError as error:
                if "live_sink" not in call or "live_sink" not in str(error):
                    raise
                call.pop("live_sink")
                stream = self._inner.astream(input, **call)
            from ..stream import AsyncStream

            _dispatch_lifecycle(self._inner, config)
            requested = call.get("stream_mode")
            wants_tools = requested == "tools" or (
                isinstance(requested, (list, tuple)) and "tools" in requested
            )
            multi = isinstance(requested, (list, tuple))
            from ._tool_events import _maybe_convert

            async for chunk in AsyncStream(stream):
                chunk = _maybe_convert(chunk, multi) if wants_tools else chunk
                yield _strip_v2_metadata_part(chunk) if strip_v2 else chunk
            return
        # Async generator over the synchronous stream. Every `next()` hops to a worker thread:
        # iterating the live stream on the loop thread would freeze the process and make the
        # generator uncancellable.
        loop = asyncio.get_running_loop()
        chunks = await asyncio.to_thread(
            self.stream, input, config, durability=durability, **kwargs
        )
        iterator = iter(chunks)
        sentinel = object()
        try:
            while True:
                chunk = await loop.run_in_executor(None, next, iterator, sentinel)
                if chunk is sentinel:
                    return
                yield chunk
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()

    def batch(
        self,
        inputs: Sequence[Any],
        config: Any = None,
        *,
        return_exceptions: bool = False,
        **kwargs: Any,
    ) -> list[Any]:
        call = _call_kwargs(config, None, kwargs, _BATCH_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
        coerced = [self._coerce_state_input(item) for item in inputs]
        return self._inner.batch(coerced, return_exceptions=return_exceptions, **call)

    async def abatch(
        self,
        inputs: Sequence[Any],
        config: Any = None,
        *,
        return_exceptions: bool = False,
        **kwargs: Any,
    ) -> list[Any]:
        if getattr(self._inner, "_native_async", False):
            call = _call_kwargs(config, None, kwargs, _BATCH_KWARGS, getattr(self, "_context_schema", None) or getattr(self, "_builder_context_schema", None))
            coerced = [self._coerce_state_input(item) for item in inputs]
            return await self._inner.abatch(
                coerced, return_exceptions=return_exceptions, **call
            )
        return await asyncio.to_thread(
            self.batch, inputs, config, return_exceptions=return_exceptions, **kwargs
        )

    # `langchain_core.Runnable` also defines these two, but its defaults reject compiled graphs;
    # the extension's v3 event stream is the one that must be used. The native method takes
    # `thread_id` (not a config dict), so the thread is read out of the config here.
    def stream_events(
        self,
        input: Any = None,
        config: Any = None,
        *,
        version: str = "v3",
        transformers: Any = None,
        **kwargs: Any,
    ) -> Any:
        from ..stream._events import stream_events as _stream_events

        thread_id = _thread_id_of(config)
        if thread_id is not None:
            kwargs.setdefault("thread_id", thread_id)
        return _stream_events(
            self,
            input,
            version=version,
            transformers=transformers,
            compile_transformers=getattr(self._inner, "stream_transformers", None) or None,
            **kwargs,
        )

    def astream_events(
        self,
        input: Any = None,
        config: Any = None,
        *,
        version: str = "v3",
        transformers: Any = None,
        **kwargs: Any,
    ) -> Any:
        # LangGraph returns an awaitable for v3 and an async generator for v2, so this must stay a
        # plain `def` that hands back whichever the shim produces.
        from ..stream._events import astream_events as _astream_events

        thread_id = _thread_id_of(config)
        if thread_id is not None:
            kwargs.setdefault("thread_id", thread_id)
        return _astream_events(
            self,
            input,
            version=version,
            transformers=transformers,
            compile_transformers=getattr(self._inner, "stream_transformers", None) or None,
            **kwargs,
        )


CompiledGraph = CompiledStateGraph

# `langgraph_rs.pregel.protocol` registers the compiled graphs while the package is still being
# imported, i.e. before this facade exists; register it again now that it does.
try:  # pragma: no cover - import cycle during startup
    from ..pregel.protocol import PregelProtocol

    PregelProtocol.register(CompiledStateGraph)
except Exception:  # pragma: no cover
    pass

def _run_signature(*, streaming: bool) -> inspect.Signature:
    """LangGraph's public `invoke` / `stream` parameter list.

    The extension accepts the same keywords through `**kwargs`; this signature makes
    `inspect.signature` report them the way LangGraph does.
    """
    parameters = [
        inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD),
        inspect.Parameter(
            "input",
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            annotation="InputT | Command | None",
        ),
        inspect.Parameter(
            "config",
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            default=None,
            annotation="RunnableConfig | None",
        ),
        inspect.Parameter(
            "context",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="ContextT | None",
        ),
        inspect.Parameter(
            "stream_mode",
            inspect.Parameter.KEYWORD_ONLY,
            default=(None if streaming else "values"),
            annotation=(
                "StreamMode | Sequence[StreamMode] | None"
                if streaming
                else "StreamMode"
            ),
        ),
        inspect.Parameter(
            "print_mode",
            inspect.Parameter.KEYWORD_ONLY,
            default=(),
            annotation="StreamMode | Sequence[StreamMode]",
        ),
        inspect.Parameter(
            "output_keys",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="str | Sequence[str] | None",
        ),
        inspect.Parameter(
            "interrupt_before",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="All | Sequence[str] | None",
        ),
        inspect.Parameter(
            "interrupt_after",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="All | Sequence[str] | None",
        ),
        inspect.Parameter(
            "durability",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="Durability | None",
        ),
        inspect.Parameter(
            "control",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation="RunControl | None",
        ),
    ]
    if streaming:
        parameters.extend(
            [
                inspect.Parameter(
                    "subgraphs",
                    inspect.Parameter.KEYWORD_ONLY,
                    default=False,
                    annotation="bool",
                ),
                inspect.Parameter(
                    "debug",
                    inspect.Parameter.KEYWORD_ONLY,
                    default=None,
                    annotation="bool | None",
                ),
            ]
        )
    parameters.extend(
        [
            inspect.Parameter(
                "version",
                inspect.Parameter.KEYWORD_ONLY,
                default="v1",
                annotation="Literal['v1', 'v2']",
            ),
            inspect.Parameter(
                "kwargs",
                inspect.Parameter.VAR_KEYWORD,
                annotation=(
                    "Unpack[DeprecatedKwargs]" if streaming else "Any"
                ),
            ),
        ]
    )
    return inspect.Signature(
        parameters,
        return_annotation=(
            "Iterator[dict[str, Any] | Any]"
            if streaming
            else "dict[str, Any] | Any"
        ),
    )


for _method in (CompiledStateGraph.invoke, CompiledStateGraph.ainvoke):
    setattr(_method, "__signature__", _run_signature(streaming=False))
for _method in (CompiledStateGraph.stream, CompiledStateGraph.astream):
    setattr(_method, "__signature__", _run_signature(streaming=True))
setattr(
    CompiledStateGraph.astream,
    "__signature__",
    _run_signature(streaming=True).replace(
        return_annotation="AsyncIterator[dict[str, Any] | Any]"
    ),
)

__getattr__ = module_getattr(__name__, globals(), _MISSING)


# LangGraph's compiled graph *is* a `Pregel`; registering keeps `isinstance` true without
# shadowing the native methods the facade forwards.
_Pregel.register(CompiledStateGraph)
