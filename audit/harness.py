"""Case registry and differential runner for the langgraph-rs audit."""
from __future__ import annotations

import importlib
import json
import pkgutil
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

HERE = Path(__file__).resolve().parent
REPORT = HERE / "report.json"

#: Documented/intentional differences. A case whose name contains one of these keys is
#: reported as "known" (still measured) instead of failing the run.
KNOWN: dict[str, str] = {}


def known(prefix: str, reason: str) -> None:
    KNOWN[prefix] = reason


@dataclass
class Case:
    name: str
    group: str
    fn: Callable[[Any], Any]
    known_reason: str | None = None


CASES: list[Case] = []


def case(name: str, group: str):
    def register(fn: Callable[[Any], Any]) -> Callable[[Any], Any]:
        CASES.append(Case(name=name, group=group, fn=fn))
        return fn

    return register


def _run(fn: Callable[[Any], Any], engine: Any) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        result = fn(engine)
        outcome: dict[str, Any] = {"kind": "value", "value": result}
    except BaseException as exc:  # noqa: BLE001 - the comparison is the point
        outcome = {
            "kind": "error",
            "type": type(exc).__name__,
            "message": str(exc),
            "module": type(exc).__module__,
        }
    outcome["seconds"] = round(time.perf_counter() - started, 4)
    return outcome


def _first_difference(a: Any, b: Any, path: str = "") -> str | None:
    if type(a) is not type(b):
        if isinstance(a, (int, float)) and isinstance(b, (int, float)):
            pass
        else:
            return f"{path or '.'}: type {type(a).__name__} != {type(b).__name__} ({a!r} vs {b!r})"
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a) != set(b):
            return f"{path or '.'}: keys {sorted(a)} != {sorted(b)}"
        for key in a:
            diff = _first_difference(a[key], b[key], f"{path}.{key}" if path else str(key))
            if diff:
                return diff
        return None
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        if len(a) != len(b):
            return f"{path or '.'}: length {len(a)} != {len(b)}"
        for index, (left, right) in enumerate(zip(a, b)):
            diff = _first_difference(left, right, f"{path}[{index}]")
            if diff:
                return diff
        return None
    if a != b:
        return f"{path or '.'}: {a!r} != {b!r}"
    return None


def run(modules: list[str] | None = None, filter_text: str | None = None, verbose: bool = False) -> int:
    if modules:
        for module in modules:
            importlib.import_module(module)
    else:
        for info in sorted(pkgutil.iter_modules([str(HERE)]), key=lambda i: i.name):
            if info.name.startswith("cases_"):
                importlib.import_module(f"audit.{info.name}")
    selected = [
        c
        for c in CASES
        if not filter_text
        or filter_text.lower() in c.name.lower()
        or filter_text.lower() in c.group.lower()
    ]
    records = []
    failures = 0
    known_hits = 0
    for item in selected:
        lg = _run(item.fn, _engine("langgraph"))
        rs = _run(item.fn, _engine("langgraph_rs"))
        if lg["kind"] != rs["kind"]:
            diff = f"outcome kind {lg['kind']} != {rs['kind']}"
        elif lg["kind"] == "error":
            diff = None
            if lg["type"] != rs["type"]:
                diff = f"error type {lg['type']} != {rs['type']}"
            elif lg["message"] != rs["message"]:
                diff = f"error message {lg['message']!r} != {rs['message']!r}"
        else:
            diff = _first_difference(lg["value"], rs["value"])
        known_reason = next((reason for prefix, reason in KNOWN.items() if prefix in item.name), None)
        equal = diff is None
        if not equal:
            if known_reason:
                known_hits += 1
            else:
                failures += 1
        records.append(
            {
                "name": item.name,
                "group": item.group,
                "equal": equal,
                "known": bool(known_reason) and not equal,
                "known_reason": known_reason if not equal else None,
                "diff": diff,
                "lg": lg,
                "rs": rs,
            }
        )
        mark = "ok  " if equal else ("known" if known_reason else "FAIL")
        print(f"{mark:<5} [{item.group}] {item.name}")
        if diff:
            print(f"      {diff}")
            if verbose:
                print(f"      lg: {json.dumps(lg, default=repr)[:1200]}")
                print(f"      rs: {json.dumps(rs, default=repr)[:1200]}")

    REPORT.write_text(json.dumps(records, indent=2, default=repr) + "\n", encoding="utf-8")
    total = len(selected)
    print(f"\n{total - failures - known_hits}/{total} equivalent, {known_hits} known differences, {failures} failures")
    print(f"report: {REPORT}")
    return 1 if failures else 0


_CACHE: dict[str, Any] = {}


def _engine(name: str) -> Any:
    if name not in _CACHE:
        import audit.engines as engines

        _CACHE[name] = engines.LG if name == "langgraph" else engines.RS
    return _CACHE[name]


def safe(fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except BaseException as exc:  # noqa: BLE001
        return {"error": type(exc).__name__, "message": str(exc), "traceback": traceback.format_exc(limit=3)}