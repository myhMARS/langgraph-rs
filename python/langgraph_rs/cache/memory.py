"""``langgraph.cache.memory`` equivalents."""

from __future__ import annotations

import datetime
import threading
from collections.abc import Mapping, Sequence
from typing import Any

from .._compat import module_getattr, re_export
from ..checkpoint.serde import JsonPlusSerializer, SerializerProtocol
from .base import BaseCache, FullKey, Namespace, ValueT

__all__ = [
    "BaseCache",
    "FullKey",
    "InMemoryCache",
    "Namespace",
    "SerializerProtocol",
    "ValueT",
]


class InMemoryCache(BaseCache[ValueT]):
    """LangGraph's in-memory cache with the full `BaseCache` protocol."""

    def __init__(
        self,
        serde: SerializerProtocol | None = None,
        *,
        max_entries: int | None = None,
    ) -> None:
        self.serde = serde or JsonPlusSerializer()
        self._cache: dict[Namespace, dict[str, tuple[Any, float | None]]] = {}
        self._lock = threading.RLock()
        self._max_entries = max_entries

    def get(self, keys: Sequence[FullKey]) -> dict[FullKey, ValueT]:
        values: dict[FullKey, ValueT] = {}
        if not keys:
            return values
        now = datetime.datetime.now(datetime.timezone.utc).timestamp()
        with self._lock:
            for ns, key in keys:
                namespace = tuple(ns)
                entries = self._cache.get(namespace)
                if not entries or key not in entries:
                    continue
                value, expiry = entries[key]
                if expiry is not None and now >= expiry:
                    del entries[key]
                    continue
                values[FullKey(namespace, key)] = value  # type: ignore[assignment]
        return values

    async def aget(self, keys: Sequence[FullKey]) -> dict[FullKey, ValueT]:
        return self.get(keys)

    def set(self, pairs: Any) -> None:
        items = pairs.items() if isinstance(pairs, Mapping) else pairs
        now = datetime.datetime.now(datetime.timezone.utc)
        with self._lock:
            for (ns, key), value in items:
                entry, ttl = value if isinstance(value, tuple) else (value, None)
                expiry = (
                    (now + datetime.timedelta(seconds=ttl)).timestamp()
                    if isinstance(ttl, (int, float))
                    else None
                )
                namespace = tuple(ns)
                self._cache.setdefault(namespace, {})[key] = (entry, expiry)
            if self._max_entries is not None:
                self._trim()

    async def aset(self, pairs: Any) -> None:
        self.set(pairs)

    def clear(self, namespaces: Sequence[Namespace] | None = None) -> None:
        with self._lock:
            if namespaces is None:
                self._cache.clear()
            else:
                for namespace in namespaces:
                    self._cache.pop(tuple(namespace), None)

    async def aclear(self, namespaces: Sequence[Namespace] | None = None) -> None:
        self.clear(namespaces)

    def _trim(self) -> None:
        limit = self._max_entries or 0
        count = sum(len(entries) for entries in self._cache.values())
        while count > limit:
            for namespace, entries in list(self._cache.items()):
                if entries:
                    entries.pop(next(iter(entries)))
                    count -= 1
                    break
            else:
                return

    def __len__(self) -> int:
        with self._lock:
            return sum(len(entries) for entries in self._cache.values())

    def len(self) -> int:
        return len(self)

    def __repr__(self) -> str:
        return f"InMemoryCache(len={len(self)})"


_PythonInMemoryCache = InMemoryCache
_MISSING = re_export(globals(), __all__)
# The extension also exposes a native `InMemoryCache`; the Python class above is the protocol
# implementation engine calls go through, so restore it after re-exporting the other names.
InMemoryCache = _PythonInMemoryCache  # type: ignore[misc]
__getattr__ = module_getattr(__name__, globals(), _MISSING)
