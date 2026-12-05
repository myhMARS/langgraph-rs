"""Dataclass / Pydantic state schemas for the Python builder.

LangGraph accepts a dataclass or a Pydantic model as the state schema, hands each node an
*instance* of it, accepts an instance as input, and lets a node return an instance. The engine
works on JSON channels, so this module reproduces LangGraph's conversion rules at the Python
boundary:

* a state object is built as ``schema(**channels)`` (missing fields fall back to the schema's
  defaults, Pydantic validation runs);
* an object is turned into writes with LangGraph's ``get_update_as_tuples`` rules (Pydantic:
  only fields that are set, non-``None``, or have a non-``None`` default; dataclass: every
  non-``None`` field).
"""
from __future__ import annotations

import dataclasses
import inspect
from typing import Any

_MISSING = object()


def is_model_schema(schema: Any) -> bool:
    """Whether `schema` is a Pydantic model class or a dataclass class."""
    if not isinstance(schema, type):
        return False
    try:
        from pydantic import BaseModel

        if issubclass(schema, BaseModel):
            return True
    except Exception:  # pragma: no cover - pydantic ships with langchain-core
        pass
    return dataclasses.is_dataclass(schema)


def field_names(schema: type) -> list[str]:
    """Declared field names, in declaration order."""
    if dataclasses.is_dataclass(schema):
        return [field.name for field in dataclasses.fields(schema)]
    return list(getattr(schema, "model_fields", {}))


def state_from_channels(schema: type, state: Any) -> Any:
    """Build a state instance from the engine's channel mapping."""
    if not isinstance(state, dict):
        return state
    known = set(field_names(schema))
    return schema(**{key: value for key, value in state.items() if key in known})


def _is_pydantic_model(value: Any) -> bool:
    try:
        from pydantic import BaseModel
    except Exception:  # pragma: no cover
        return False
    return isinstance(value, BaseModel)


def update_writes(value: Any, keys: Any) -> dict[str, Any]:
    """LangGraph's ``get_update_as_tuples``: an object's writes over `keys`."""
    if isinstance(value, dict):
        return value
    if _is_pydantic_model(value):
        keep: Any = getattr(value, "model_fields_set", set())
        defaults = {
            name: getattr(field, "default", _MISSING)
            for name, field in type(value).model_fields.items()
        }
    else:
        keep = None
        defaults = {}
    updates: dict[str, Any] = {}
    for key in keys:
        item = getattr(value, key, _MISSING)
        if item is _MISSING:
            continue
        if (
            item is not None
            or defaults.get(key, _MISSING) is not None
            or (keep is not None and key in keep)
        ):
            updates[key] = item
    return updates


def coerce_input(value: Any, schema: type) -> Any:
    """Turn an input state object into the mapping the engine expects."""
    if value is None or isinstance(value, dict):
        return value
    if isinstance(value, schema):
        return update_writes(value, field_names(schema))
    return value


def coerce_update(value: Any, schema: type) -> Any:
    """Turn a node's returned object into writes, leaving dicts and controls alone."""
    if isinstance(value, schema) and not isinstance(value, dict):
        return update_writes(value, field_names(schema))
    return value


def wrap_action(action: Any, schema: type) -> Any:
    """Wrap a node so it sees a state instance and may return one."""
    keys = field_names(schema)
    if inspect.iscoroutinefunction(action):

        async def async_wrapper(state: Any) -> Any:
            result = await action(state_from_channels(schema, state))
            return coerce_update(result, schema)

        async_wrapper.__wrapped__ = action  # type: ignore[attr-defined]
        return async_wrapper

    def wrapper(state: Any) -> Any:
        result = action(state_from_channels(schema, state))
        return coerce_update(result, schema)

    wrapper.__wrapped__ = action  # type: ignore[attr-defined]
    return wrapper


def wrap_router(router: Any, schema: type) -> Any:
    """Wrap a conditional-edge router so it sees a state instance, like a node does."""
    if inspect.iscoroutinefunction(router):

        async def async_wrapper(state: Any) -> Any:
            return await router(state_from_channels(schema, state))

        async_wrapper.__wrapped__ = router  # type: ignore[attr-defined]
        return async_wrapper

    def wrapper(state: Any) -> Any:
        return router(state_from_channels(schema, state))

    wrapper.__wrapped__ = router  # type: ignore[attr-defined]
    return wrapper