"""Check an installed `langgraph-rs`: every module imports and every exported name resolves.

`python/check_types.py` and `python/gen_stub.py` validate the source tree; this validates the
artefact a user gets from `pip install`. It caught two names advertised in `langgraph_rs.stream.__all__`
that the module never imported, which no other gate sees.

    pip install dist/langgraph_rs-*.whl
    python python/check_wheel_surface.py
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import os
import pkgutil
import sys
import tempfile

# This file sits next to the source tree, and `sys.path[0]` is the script's directory, so importing
# `langgraph_rs` here would pick up the checkout instead of the installed wheel. Drop it before the
# import instead of relying on `-P`, which only exists from Python 3.11.
_HERE = os.path.dirname(os.path.abspath(__file__))
if sys.path and os.path.abspath(sys.path[0] or "") == _HERE:
    del sys.path[0]

# The surface a LangGraph user reaches for first: `from langgraph_rs.<module> import <name>`.
SURFACE = {
    "langgraph_rs.graph": [
        "StateGraph",
        "START",
        "END",
        "CompiledStateGraph",
        "MessageGraph",
        "MessagesState",
    ],
    "langgraph_rs.types": ["Command", "Send", "interrupt", "StreamMode", "RetryPolicy", "TimeoutPolicy"],
    "langgraph_rs.checkpoint.memory": ["InMemorySaver"],
    "langgraph_rs.checkpoint.sqlite": ["SqliteSaver", "AsyncSqliteSaver"],
    "langgraph_rs.checkpoint.postgres": ["PostgresSaver", "AsyncPostgresSaver"],
    "langgraph_rs.checkpoint.redis": ["RedisSaver", "AsyncRedisSaver"],
    "langgraph_rs.store.memory": ["InMemoryStore"],
    "langgraph_rs.prebuilt": ["ToolNode", "create_react_agent"],
    "langgraph_rs.func": ["entrypoint", "task"],
    "langgraph_rs.graph.message": ["add_messages"],
    "langgraph_rs.channels": ["LastValue", "Topic", "BinaryOperatorAggregate"],
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verbose", action="store_true", help="print the module list")
    parser.add_argument(
        "--source",
        action="store_true",
        help="audit the source tree on PYTHONPATH instead of an installed distribution",
    )
    args = parser.parse_args(argv)

    import langgraph_rs

    failures: list[str] = []
    print(f"python {sys.version.split()[0]} | langgraph_rs {getattr(langgraph_rs, '__version__', 'n/a')}")
    print(f"package: {langgraph_rs.__file__}")

    # Belt and braces: if the checkout still shadows the installed package, say so instead of
    # auditing the wrong tree. `--source` opts into exactly that, for the CI job that assembles the
    # package with `build_package.py`.
    from_source_tree = os.path.dirname(os.path.abspath(langgraph_rs.__file__)) == os.path.join(
        _HERE, "langgraph_rs"
    )
    if from_source_tree and not args.source:
        print("FAIL the source tree was imported, not the installed package; pass --source to allow it")
        return 1

    modules = {"langgraph_rs"}
    modules.update(info.name for info in pkgutil.walk_packages(langgraph_rs.__path__, "langgraph_rs."))

    imported = 0
    for name in sorted(modules):
        try:
            importlib.import_module(name)
            imported += 1
            if args.verbose:
                print(f"  ok {name}")
        except Exception as error:  # noqa: BLE001 - every failure is a finding
            failures.append(f"module {name}: {type(error).__name__}: {error}")
    print(f"modules imported: {imported}/{len(modules)}")

    checked = 0
    for name in sorted(modules):
        try:
            module = importlib.import_module(name)
        except Exception:  # noqa: BLE001 - already reported
            continue
        for attribute in getattr(module, "__all__", []):
            checked += 1
            try:
                getattr(module, attribute)
            except Exception as error:  # noqa: BLE001
                failures.append(f"attribute {name}.{attribute}: {type(error).__name__}: {error}")
    print(f"exported names resolved: {checked}")

    total = sum(len(names) for names in SURFACE.values())
    missing = 0
    for module_name, attributes in SURFACE.items():
        try:
            module = importlib.import_module(module_name)
        except Exception as error:  # noqa: BLE001
            failures.append(f"module {module_name}: {type(error).__name__}: {error}")
            missing += len(attributes)
            continue
        for attribute in attributes:
            if not hasattr(module, attribute):
                failures.append(f"surface {module_name}.{attribute}: missing")
                missing += 1
    print(f"core surface: {total - missing}/{total} present")

    # A program that walks the documented path: a graph, a SQLite saver, history, then async.
    try:
        from langgraph_rs.checkpoint.sqlite import SqliteSaver

        graph = langgraph_rs.StateGraph({"value": "last_value", "log": "append"})
        graph.add_node("work", lambda state: {"value": state["value"] + 1, "log": ["work"]})
        graph.add_edge(langgraph_rs.START, "work")
        graph.add_edge("work", langgraph_rs.END)

        config = {"configurable": {"thread_id": "surface"}}
        # The saver holds the SQLite handle for its own lifetime (a documented difference from
        # LangGraph, where the context manager closes it), so drop it before the directory goes.
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        with SqliteSaver.from_conn_string(os.path.join(scratch.name, "surface.db")) as saver:
            app = graph.compile(checkpointer=saver)
            result = app.invoke({"value": 0}, config)
            history = len(list(app.get_state_history(config)))
        del saver, app
        scratch.cleanup()
        print(f"sqlite run: {result} | history entries: {history}")
        if result.get("value") != 1:
            failures.append(f"sqlite run returned {result!r}")

        async def run() -> dict:
            builder = langgraph_rs.AsyncStateGraph({"value": "last_value"})
            builder.add_node("inc", lambda state: {"value": state["value"] + 1})
            builder.add_edge(langgraph_rs.START, "inc")
            builder.add_edge("inc", langgraph_rs.END)
            return await builder.compile().ainvoke({"value": 10})

        async_result = asyncio.run(run())
        print(f"async run: {async_result}")
        if async_result.get("value") != 11:
            failures.append(f"async run returned {async_result!r}")
    except Exception as error:  # noqa: BLE001
        failures.append(f"smoke run: {type(error).__name__}: {error}")

    if failures:
        print(f"FAILURES: {len(failures)}")
        for line in failures:
            print(f"  {line}")
        return 1

    print("surface ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())