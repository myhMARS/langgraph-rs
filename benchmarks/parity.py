"""Behavior + performance parity between Python LangGraph and langgraph-rs bindings.

Each scenario builds the same graph on both engines, compares observable behavior, and
records a small benchmark. Run from the repository root after building the extension:

    python benchmarks/parity.py

The script writes ``benchmarks/parity_results.json`` and ``benchmarks/PARITY.md``.
"""

from __future__ import annotations

import asyncio
import json
import operator
import os
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Annotated, TypedDict

import langgraph_rs as rs
from langgraph.checkpoint.memory import InMemorySaver as LgInMemorySaver
from langgraph.graph import END, START, StateGraph as LgStateGraph
from langgraph.cache.memory import InMemoryCache as LgCache
from langgraph.config import get_store as lg_get_store
from langgraph.func import entrypoint as lg_entrypoint, task as lg_task
from langgraph.managed import IsLastStep, RemainingSteps
from langgraph.store.memory import InMemoryStore as LgInMemoryStore
from langgraph.store.base import (
    GetOp as LgGetOp,
    ListNamespacesOp as LgListNamespacesOp,
    PutOp as LgPutOp,
    SearchOp as LgSearchOp,
)
from langgraph.types import CachePolicy as LgCachePolicy, TimeoutPolicy as LgTimeoutPolicy
from langgraph.types import Command as LgCommand
from langgraph.types import interrupt as LG_INTERRUPT, RetryPolicy as LgRetryPolicy, Send as LgSend
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode as LgToolNode
from langgraph.prebuilt import create_react_agent as LgCreateReactAgent
from langgraph.prebuilt import ValidationNode as LgValidationNode
from langgraph.prebuilt import create_react_agent as LgCreateReactAgent
from langgraph.types import interrupt as lg_interrupt

HERE = Path(__file__).resolve().parent


class LgPendingState(TypedDict):
    log: Annotated[list, operator.add]


class LgDeferredState(TypedDict):
    log: Annotated[list, operator.add]


class LgSendState(TypedDict):
    log: Annotated[list, operator.add]
    value: int


class LgCommandState(TypedDict, total=False):
    value: int
    seeded: int


class LgManagedState(TypedDict, total=False):
    value: str
    remaining_steps: RemainingSteps
    is_last_step: IsLastStep
def message_field(message, key, default=None):
    """Read a message field regardless of dict/object representation."""
    if isinstance(message, dict):
        return message.get(key, default)
    return getattr(message, key, default)


def run_big_state_scenario() -> list[dict]:
    """A large (256 KB) channel value must survive every superstep and every checkpoint.

    This covers the value-sharing paths (checkpoint `Arc`, persisted values, snapshot reads):
    the graph rewrites the blob on each step, and both the final state and a `get_state` read
    are compared against LangGraph.
    """
    results = []
    blob = "x" * (256 * 1024)

    class LgBigState(TypedDict):
        blob: str
        value: int

    def lg_graph():
        graph = LgStateGraph(LgBigState)
        for index in range(4):
            graph.add_node(f"n{index}", lambda state: {"blob": state["blob"], "value": state["value"] + 1})
            graph.add_edge(f"n{index}", f"n{index + 1}" if index < 3 else END)
        graph.add_edge(START, "n0")
        return graph.compile(LgInMemorySaver())

    def rs_graph():
        graph = rs.StateGraph({"blob": "last_value", "value": "last_value"})
        for index in range(4):
            graph.add_node(
                f"n{index}",
                lambda state: {"blob": state["blob"], "value": state["value"] + 1},
            )
            if index == 0:
                graph.add_edge(rs.START, f"n{index}")
            if index < 3:
                graph.add_edge(f"n{index}", f"n{index + 1}")
        graph.set_finish_point("n3")
        return graph.compile(checkpointer=rs.InMemorySaver())

    lg_compiled = lg_graph()
    rs_compiled = rs_graph()
    lg_thread = {"configurable": {"thread_id": "parity-lg-big"}}
    lg_value = lg_compiled.invoke({"blob": blob, "value": 0}, lg_thread)
    rs_value = rs_compiled.invoke({"blob": blob, "value": 0}, thread_id="parity-rs-big")
    lg_state = lg_compiled.get_state(lg_thread).values
    rs_state = rs_compiled.get_state("parity-rs-big").values
    results.append(
        {
            "scenario": "big_state",
            "rs": {"value": rs_value["value"], "blob_len": len(rs_value["blob"]), "state_len": len(rs_state["blob"])},
            "lg": {"value": lg_value["value"], "blob_len": len(lg_value["blob"]), "state_len": len(lg_state["blob"])},
            "equivalent": (
                rs_value["value"] == lg_value["value"]
                and rs_value["blob"] == lg_value["blob"]
                and rs_state["blob"] == lg_state["blob"]
            ),
            "bench": {
                "rs": measure(lambda: rs_compiled.invoke({"blob": blob, "value": 0}, thread_id="parity-rs-big-bench")),
                "lg": measure(lambda: lg_compiled.invoke({"blob": blob, "value": 0}, {"configurable": {"thread_id": "parity-lg-big-bench"}})),
            },
        }
    )
    return results


def run_reducer_scenario() -> list[dict]:
    """`Annotated[list, operator.add]` must behave the same on both engines.

    The RS schema uses the callable reducer directly, which is the path that now
    concatenates lists natively; this scenario keeps it honest against LangGraph.
    """
    results = []

    class LgReducedState(TypedDict):
        log: Annotated[list, operator.add]
        value: int

    def lg_graph():
        graph = LgStateGraph(LgReducedState)
        for index in range(6):
            graph.add_node(f"n{index}", lambda state: {"log": ["x"], "value": state["value"] + 1})
            graph.add_edge(f"n{index}", f"n{index + 1}" if index < 5 else END)
        graph.add_edge(START, "n0")
        return graph.compile()

    def rs_graph():
        graph = rs.StateGraph({"log": operator.add, "value": "last_value"})
        for index in range(6):
            graph.add_node(
                f"n{index}",
                lambda state: {"log": ["x"], "value": state.get("value", 0) + 1},
            )
            if index == 0:
                graph.add_edge(rs.START, f"n{index}")
            if index < 5:
                graph.add_edge(f"n{index}", f"n{index + 1}")
        graph.set_finish_point("n5")
        return graph.compile()

    lg_compiled = lg_graph()
    rs_compiled = rs_graph()
    lg_value = lg_compiled.invoke({"log": [], "value": 0})
    rs_value = rs_compiled.invoke({"log": [], "value": 0})
    results.append(
        {
            "scenario": "reducer_add",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_compiled.invoke({"log": [], "value": 0})),
                "lg": measure(lambda: lg_compiled.invoke({"log": [], "value": 0})),
            },
        }
    )
    return results


WARMUP = 3
ITERATIONS = 100


def measure(operation) -> dict:
    for _ in range(WARMUP):
        operation()
    started = time.perf_counter()
    for _ in range(ITERATIONS):
        operation()
    seconds = time.perf_counter() - started
    return {
        "iterations": ITERATIONS,
        "ns_per_op": round(seconds * 1e9 / ITERATIONS, 1),
        "ops_per_sec": round(ITERATIONS / seconds, 1),
    }


def measure_async(operation) -> dict:
    async def run() -> float:
        for _ in range(WARMUP):
            await operation()
        started = time.perf_counter()
        for _ in range(ITERATIONS):
            await operation()
        return time.perf_counter() - started

    seconds = asyncio.run(run())
    return {
        "iterations": ITERATIONS,
        "ns_per_op": round(seconds * 1e9 / ITERATIONS, 1),
        "ops_per_sec": round(ITERATIONS / seconds, 1),
    }


def lg_async_linear():
    graph = LgStateGraph(dict)
    for index in range(5):
        name = f"n{index}"
        graph.add_node(name, lambda state: {"value": state.get("value", 0) + 1})
        graph.add_edge(START if index == 0 else f"n{index - 1}", name)
    graph.add_edge("n4", END)
    return graph.compile()


def rs_async_linear():
    graph = rs.AsyncStateGraph({"value": "last_value"})
    for index in range(5):
        graph.add_node(
            f"n{index}", lambda state: {"value": state["value"] + 1}
        )
    graph.set_entry_point("n0")
    graph.add_edge("n4", rs.END)
    for index in range(4):
        graph.add_edge(f"n{index}", f"n{index + 1}")
    return graph.compile()


def lg_linear():
    graph = LgStateGraph(dict)
    for index in range(10):
        name = f"n{index}"
        graph.add_node(name, lambda state: {"value": state.get("value", 0) + 1})
        graph.add_edge(START if index == 0 else f"n{index - 1}", name)
    graph.add_edge("n9", END)
    return graph.compile()


def rs_linear():
    graph = rs.StateGraph({"value": "last_value"})
    for index in range(10):
        graph.add_node(f"n{index}", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("n0")
    graph.add_edge("n9", rs.END)
    for index in range(9):
        graph.add_edge(f"n{index}", f"n{index + 1}")
    return graph.compile()


def lg_conditional():
    graph = LgStateGraph(dict)
    graph.add_node("start", lambda state: {"value": 1})
    graph.add_node("big", lambda state: {"value": state["value"] + 10})
    graph.add_node("small", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "start")
    graph.add_conditional_edges(
        "start", lambda state: "big" if state["value"] >= 1 else "small"
    )
    graph.add_edge("big", END)
    graph.add_edge("small", END)
    return graph.compile()


def rs_conditional():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("start", lambda state: {"value": 1})
    graph.add_node("big", lambda state: {"value": state["value"] + 10})
    graph.add_node("small", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("start")
    graph.add_conditional_edges(
        "start", lambda state: "big" if state["value"] >= 1 else "small"
    )
    graph.add_edge("big", rs.END)
    graph.add_edge("small", rs.END)
    return graph.compile()


def lg_loop():
    graph = LgStateGraph(dict)
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "inc")
    graph.add_conditional_edges(
        "inc", lambda state: "inc" if state["value"] < 5 else END
    )
    return graph.compile()


def rs_loop():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.add_conditional_edges(
        "inc", lambda state: "inc" if state["value"] < 5 else rs.END
    )
    return graph.compile()


def lg_interrupt_graph():
    def ask(state):
        return {"value": lg_interrupt({"q": "value"})}

    graph = LgStateGraph(dict)
    graph.add_node("ask", ask)
    graph.add_edge(START, "ask")
    graph.add_edge("ask", END)
    return graph.compile(checkpointer=LgInMemorySaver())


def rs_interrupt_graph():
    def ask(state):
        return {"value": rs.interrupt({"q": "value"})}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("ask", ask)
    graph.set_entry_point("ask")
    graph.set_finish_point("ask")
    return graph.compile(checkpointer=rs.InMemorySaver())


def lg_update_state():
    graph = LgStateGraph(dict)
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "inc")
    graph.add_edge("inc", END)
    return graph.compile(checkpointer=LgInMemorySaver())


def rs_update_state():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.set_finish_point("inc")
    return graph.compile(checkpointer=rs.InMemorySaver())


def lg_subgraph():
    child = LgStateGraph(dict)
    child.add_node("inc", lambda state: {"value": state["value"] + 1})
    child.add_edge(START, "inc")
    child.add_edge("inc", END)
    parent = LgStateGraph(dict)
    parent.add_node("child", child.compile())
    parent.add_node("double", lambda state: {"value": state["value"] * 2})
    parent.add_edge(START, "child")
    parent.add_edge("child", "double")
    parent.add_edge("double", END)
    return parent.compile()


def rs_subgraph():
    child = rs.StateGraph({"value": "last_value"})
    child.add_node("inc", lambda state: {"value": state["value"] + 1})
    child.set_entry_point("inc")
    child.set_finish_point("inc")
    parent = rs.StateGraph({"value": "last_value"})
    parent.add_subgraph("child", child.compile())
    parent.add_node("double", lambda state: {"value": state["value"] * 2})
    parent.set_entry_point("child")
    parent.add_edge("child", "double")
    parent.set_finish_point("double")
    return parent.compile()


def parallel_interrupt_pair() -> tuple[object, object]:
    """Two parallel nodes that both interrupt: LangGraph surfaces both and resumes by id."""

    class LgState(TypedDict, total=False):
        a: int
        b: int

    def lg_node_a(state):
        return {"a": lg_interrupt({"ask": "a"})}

    def lg_node_b(state):
        return {"b": lg_interrupt({"ask": "b"})}

    lg_graph = LgStateGraph(LgState)
    lg_graph.add_node("na", lg_node_a)
    lg_graph.add_node("nb", lg_node_b)
    lg_graph.add_edge(START, "na")
    lg_graph.add_edge(START, "nb")
    lg_graph.add_edge("na", END)
    lg_graph.add_edge("nb", END)
    lg = lg_graph.compile(checkpointer=LgInMemorySaver())

    def rs_node_a(state):
        return {"a": rs.interrupt({"ask": "a"})}

    def rs_node_b(state):
        return {"b": rs.interrupt({"ask": "b"})}

    rs_graph = rs.StateGraph({"a": "last", "b": "last"})
    rs_graph.add_node("na", rs_node_a)
    rs_graph.add_node("nb", rs_node_b)
    rs_graph.set_entry_point("na")
    rs_graph.set_entry_point("nb")
    rs_graph.set_finish_point("na")
    rs_graph.set_finish_point("nb")
    return lg, rs_graph.compile(checkpointer=rs.InMemorySaver())


def subgraph_updates_pair():
    """A parent node that runs a subgraph reports its own `updates` chunk, as LangGraph does."""

    class LgState(TypedDict, total=False):
        value: int

    lg_sub = LgStateGraph(LgState)
    lg_sub.add_node("inner", lambda state: {"value": (state.get("value") or 0) + 1})
    lg_sub.add_edge(START, "inner")
    lg_sub.add_edge("inner", END)
    lg_par = LgStateGraph(LgState)
    lg_par.add_node("first", lambda state: {"value": 5})
    lg_par.add_node("sub", lg_sub.compile())
    lg_par.add_node("after", lambda state: {"value": (state.get("value") or 0) + 10})
    lg_par.add_edge(START, "first")
    lg_par.add_edge("first", "sub")
    lg_par.add_edge("sub", "after")
    lg_par.add_edge("after", END)

    rs_sub = rs.StateGraph({"value": "last"})
    rs_sub.add_node("inner", lambda state: {"value": (state.get("value") or 0) + 1})
    rs_sub.set_entry_point("inner")
    rs_sub.set_finish_point("inner")
    rs_par = rs.StateGraph({"value": "last"})
    rs_par.add_node("first", lambda state: {"value": 5})
    rs_par.add_node("sub", rs_sub.compile())
    rs_par.add_node("after", lambda state: {"value": (state.get("value") or 0) + 10})
    rs_par.set_entry_point("first")
    rs_par.add_edge("first", "sub")
    rs_par.add_edge("sub", "after")
    rs_par.set_finish_point("after")
    return lg_par.compile(), rs_par.compile()


def task_triggers_pair():
    """Task triggers name the scheduling channel: `branch:to:<node>` and `__pregel_push`."""

    class LgState(TypedDict, total=False):
        value: int
        log: Annotated[list, operator.add]

    lg_linear = LgStateGraph(LgState)
    lg_linear.add_node("a", lambda state: {"value": 1})
    lg_linear.add_node("b", lambda state: {"value": 2})
    lg_linear.add_edge(START, "a")
    lg_linear.add_edge("a", "b")
    lg_linear.add_edge("b", END)

    rs_linear = rs.StateGraph({"value": "last", "log": "append"})
    rs_linear.add_node("a", lambda state: {"value": 1})
    rs_linear.add_node("b", lambda state: {"value": 2})
    rs_linear.set_entry_point("a")
    rs_linear.add_edge("a", "b")
    rs_linear.set_finish_point("b")

    lg_fan = LgStateGraph(LgState)
    lg_fan.add_node("work", lambda state: {"log": [state.get("value")]})
    lg_fan.add_conditional_edges(
        START, lambda state: [LgSend("work", {"value": 1}), LgSend("work", {"value": 2})]
    )
    lg_fan.add_edge("work", END)

    rs_fan = rs.StateGraph({"value": "last", "log": "append"})
    rs_fan.add_node("work", lambda state: {"log": [state.get("value")]})
    rs_fan.add_conditional_edges(
        START, lambda state: [rs.Send("work", {"value": 1}), rs.Send("work", {"value": 2})]
    )
    rs_fan.set_finish_point("work")
    return lg_linear.compile(), rs_linear.compile(), lg_fan.compile(), rs_fan.compile()


class _MessagesState(TypedDict):
    messages: Annotated[list, add_messages]


class _DeferState(TypedDict, total=False):
    log: Annotated[list, operator.add]
    value: int


def run_subgraph_events_scenario() -> list[dict]:
    """`astream_events` nests subgraph runs like LangGraph."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        import asyncio

        if engine == "lg":
            child = LgStateGraph(LgState)
            child.add_node("c", lambda state: {"value": 1})
            child.add_edge(START, "c")
            child.add_edge("c", END)
            parent = LgStateGraph(LgState)
            parent.add_node("sub", child.compile())
            parent.add_edge(START, "sub")
            parent.add_edge("sub", END)
        else:
            child = rs.StateGraph({"value": "last_value"})
            child.add_node("c", lambda state: {"value": 1})
            child.add_edge(rs.START, "c")
            child.add_edge("c", rs.END)
            parent = rs.StateGraph({"value": "last_value"})
            parent.add_node("sub", child.compile())
            parent.add_edge(rs.START, "sub")
            parent.add_edge("sub", rs.END)
        app = parent.compile()

        async def collect_events():
            return [
                event async for event in app.astream_events({"value": 0}, version="v2")
            ]

        events = asyncio.run(collect_events())
        return {
            "sequence": [[item["event"], item["name"]] for item in events],
            "depths": [
                [item["name"], len(item["parent_ids"])] for item in events
            ],
            "chunks": [
                item["data"]["chunk"]
                for item in events
                if item["event"] == "on_chain_stream" and item["name"] == "LangGraph"
            ],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "subgraph_events",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_stream_events_scenario() -> list[dict]:
    """`astream_events` emits the same event sequence as LangGraph."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        import asyncio

        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"value": state["value"] + 1})
            graph.add_edge(START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", END)
        else:
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"value": state["value"] + 1})
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", rs.END)
        app = graph.compile()

        async def collect_events():
            return [
                event async for event in app.astream_events({"value": 0}, version="v2")
            ]

        events = asyncio.run(collect_events())
        return {
            "sequence": [[item["event"], item["name"]] for item in events],
            "graph_chunks": sum(
                1
                for item in events
                if item["event"] == "on_chain_stream" and item["name"] == "LangGraph"
            ),
            # The shared metadata subset (LangGraph adds task-level keys this engine omits).
            "metadata": [
                [
                    item["metadata"].get("ls_integration"),
                    item["metadata"].get("langgraph_node"),
                    item["metadata"].get("langgraph_step"),
                ]
                for item in events
            ],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "stream_events",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_checkpoint_shape_scenario() -> list[dict]:
    """`get_state_history` rows (step, source, values, next) match LangGraph's."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": state.get("value", 0) + 1})
            graph.add_edge(START, "a")
            graph.add_edge("a", END)
            app = graph.compile(checkpointer=LgInMemorySaver())
        else:
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("a", lambda state: {"value": state.get("value", 0) + 1})
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", rs.END)
            app = graph.compile(checkpointer=rs.InMemorySaver())
        config = {"configurable": {"thread_id": "shape"}}
        app.invoke({"value": 0}, config)
        app.invoke({"value": 10}, config)
        return {
            "rows": [
                [
                    snapshot.metadata.get("step"),
                    snapshot.metadata.get("source"),
                    dict(snapshot.values),
                    list(snapshot.next),
                ]
                for snapshot in app.get_state_history(config)
            ]
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "checkpoint_shape",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def _is_invalid_resume(error: BaseException) -> bool:
    """Each side's own `is_invalid_resume` helper."""
    try:
        return bool(rs.errors.is_invalid_resume(error))
    except Exception:  # pragma: no cover - the LG side has its own module
        from langgraph.errors import is_invalid_resume

        return bool(is_invalid_resume(error))


def run_interrupt_object_scenario() -> list[dict]:
    """`Interrupt` field equality/repr and the ambiguous-resume error."""

    def collect(engine):
        if engine == "lg":
            from langgraph.types import Interrupt as Intr
        else:
            Intr = rs.Interrupt
        left, right = Intr("v"), Intr("v")
        try:
            hash(left)
            hashable = True
        except TypeError:
            hashable = False

        if engine == "lg":
            from langgraph.types import Command as Cmd
            from langgraph.checkpoint.memory import InMemorySaver

            interrupt_fn = LG_INTERRUPT
            graph_cls = LgStateGraph
            state = TypedDict("S", {"x": int, "y": int}, total=False)
        else:
            Cmd = rs.Command
            InMemorySaver = rs.InMemorySaver
            interrupt_fn = rs.interrupt
            graph_cls = rs.StateGraph
            state = {"x": "last_value", "y": "last_value"}

        def first(s):
            interrupt_fn("a?")
            return {"x": 1}

        def second(s):
            interrupt_fn("b?")
            return {"y": 1}

        graph = graph_cls(state)
        graph.add_node("a", first)
        graph.add_node("b", second)
        if engine == "lg":
            graph.add_edge(START, "a")
            graph.add_edge(START, "b")
            graph.add_edge("a", END)
            graph.add_edge("b", END)
        else:
            graph.add_edge(rs.START, "a")
            graph.add_edge(rs.START, "b")
            graph.add_edge("a", rs.END)
            graph.add_edge("b", rs.END)
        app = graph.compile(checkpointer=InMemorySaver())
        config = {"configurable": {"thread_id": "ambiguous"}}
        app.invoke({}, config)
        try:
            app.invoke(Cmd(resume="PLAIN"), config)
            ambiguous = None
        except BaseException as exc:
            ambiguous = type(exc).__name__
        return {
            "eq": left == right,
            "in_list": left in [right],
            "hashable": hashable,
            "repr": repr(left),
            "ambiguous": ambiguous,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "interrupt_object",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_interrupt_validation_scenario() -> list[dict]:
    """Pydantic owns resume validation; a raw JSON-schema dict is never validated."""

    def collect(engine):
        from pydantic import BaseModel

        class Decision(BaseModel):
            approved: bool
            note: str = ""

        if engine == "lg":
            from langgraph.types import Command as Cmd
            from langgraph.checkpoint.memory import InMemorySaver

            interrupt_fn = LG_INTERRUPT
            graph_cls = LgStateGraph
            state = TypedDict("S", {"ok": bool, "note": str, "got": object}, total=False)
        else:
            Cmd = rs.Command
            InMemorySaver = rs.InMemorySaver
            interrupt_fn = rs.interrupt
            graph_cls = rs.StateGraph
            state = {"ok": "last_value", "note": "last_value", "got": "last_value"}

        def model_node(s):
            decision = interrupt_fn({"q": "approve?"}, response_schema=Decision)
            return {"ok": decision.approved}

        def dict_node(s):
            return {"got": interrupt_fn("number?", response_schema={"type": "integer"})}

        def build(node):
            graph = graph_cls(state)
            graph.add_node("n", node)
            if engine == "lg":
                graph.add_edge(START, "n")
                graph.add_edge("n", END)
            else:
                graph.add_edge(rs.START, "n")
                graph.add_edge("n", rs.END)
            return graph.compile(checkpointer=InMemorySaver())

        model_app = build(model_node)
        config = {"configurable": {"thread_id": "pyd"}}
        model_app.invoke({"ok": False}, config)
        try:
            model_app.invoke(Cmd(resume={"approved": "not-a-bool"}), config)
            rejected = None
        except BaseException as exc:
            rejected = [
                type(exc).__name__,
                _is_invalid_resume(exc),
                list(model_app.get_state(config).next),
            ]
        coerced = model_app.invoke(Cmd(resume={"approved": 1}), config)

        dict_app = build(dict_node)
        dict_config = {"configurable": {"thread_id": "raw"}}
        dict_app.invoke({}, dict_config)
        accepted = dict_app.invoke(Cmd(resume={"n": "not-an-int"}), dict_config)
        return {"rejected": rejected, "coerced": coerced, "raw_schema": accepted.get("got")}

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "interrupt_validation",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_interrupt_schema_scenario() -> list[dict]:
    """Sequential interrupts and `response_schema` coercion on resume."""

    class LgState(TypedDict, total=False):
        value: list

    def collect(engine):
        from dataclasses import dataclass

        @dataclass
        class Answer:
            text: str

        if engine == "lg":
            from langgraph.types import Command as Cmd
            from langgraph.checkpoint.memory import InMemorySaver

            def ask(state):
                first = LG_INTERRUPT("first?")
                second = LG_INTERRUPT("second?")
                return {"value": [first, second]}

            def schema_node(state):
                reply = LG_INTERRUPT("q?", response_schema=Answer)
                return {"value": [type(reply).__name__, reply.text]}

            graph = LgStateGraph(LgState)
        else:
            Cmd = rs.Command
            InMemorySaver = rs.InMemorySaver

            def ask(state):
                first = rs.interrupt("first?")
                second = rs.interrupt("second?")
                return {"value": [first, second]}

            def schema_node(state):
                reply = rs.interrupt("q?", response_schema=Answer)
                return {"value": [type(reply).__name__, reply.text]}

            graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("ask", ask)
        if engine == "lg":
            graph.add_edge(START, "ask")
            graph.add_edge("ask", END)
        else:
            graph.add_edge(rs.START, "ask")
            graph.add_edge("ask", rs.END)
        app = graph.compile(checkpointer=InMemorySaver())
        config = {"configurable": {"thread_id": "seq"}}
        first = app.invoke({"value": []}, config)
        second = app.invoke(Cmd(resume="A"), config)
        third = app.invoke(Cmd(resume="B"), config)

        if engine == "lg":
            schema_graph = LgStateGraph(LgState)
        else:
            schema_graph = rs.StateGraph({"value": "last_value"})
        schema_graph.add_node("ask", schema_node)
        if engine == "lg":
            schema_graph.add_edge(START, "ask")
            schema_graph.add_edge("ask", END)
        else:
            schema_graph.add_edge(rs.START, "ask")
            schema_graph.add_edge("ask", rs.END)
        schema_app = schema_graph.compile(checkpointer=InMemorySaver())
        schema_config = {"configurable": {"thread_id": "schema"}}
        schema_app.invoke({"value": []}, schema_config)
        coerced = schema_app.invoke(Cmd(resume={"text": "hi"}), schema_config)
        return {
            "pauses": [
                [interrupt.value for interrupt in first.get("__interrupt__", [])],
                [interrupt.value for interrupt in second.get("__interrupt__", [])],
            ],
            "final": third.get("value"),
            "coerced": coerced.get("value"),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "interrupt_schema",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_add_messages_function_scenario() -> list[dict]:
    """`add_messages` is callable, input coercion matches, and the serializer round-trips."""

    def collect(engine):
        from langchain_core.messages import HumanMessage, RemoveMessage

        if engine == "lg":
            from langgraph.graph.message import add_messages
            from langgraph.checkpoint.memory import InMemorySaver
        else:
            from langgraph_rs.graph.message import add_messages

            InMemorySaver = rs.InMemorySaver
        base = [HumanMessage("a", id="1"), HumanMessage("b", id="2")]
        merged = add_messages(base, [HumanMessage("a2", id="1")])
        removed = add_messages(base, [RemoveMessage(id="1")])
        try:
            add_messages(base, [RemoveMessage(id="nope")])
            missing = None
        except BaseException as exc:
            missing = [type(exc).__name__, str(exc)]

        if engine == "lg":
            from typing import Annotated

            from langgraph.graph.message import add_messages as channel_spec

            graph = LgStateGraph(
                TypedDict("S", {"messages": Annotated[list, channel_spec]}, total=False)
            )
        else:
            graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("n", lambda state: {})
        if engine == "lg":
            graph.add_edge(START, "n")
            graph.add_edge("n", END)
        else:
            graph.add_edge(rs.START, "n")
            graph.add_edge("n", END)
        app = graph.compile()
        tuples = app.invoke({"messages": [("user", "hi")]})["messages"]
        single = app.invoke({"messages": HumanMessage("hi")})["messages"]

        serializer = InMemorySaver().serde
        kind, payload = serializer.dumps_typed([HumanMessage("hi", id="x-1")])
        restored = serializer.loads_typed((kind, payload))
        return {
            "callable": callable(add_messages),
            "merged": [(m.content, m.id) for m in merged],
            "removed": [m.content for m in removed],
            "missing": missing,
            "tuples": [[type(m).__name__, m.content] for m in tuples],
            "single": [[type(m).__name__, m.content] for m in single],
            "round_trip": [[type(m).__name__, m.id] for m in restored],
        }

    def collect_rs_safe(engine):
        # `rs.InMemorySaver().serde` is the shim serializer; the LG side has its own.
        return collect(engine)

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "add_messages_function",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_message_mutation_scenario() -> list[dict]:
    """Remove-then-add ordering, repeated removals and REMOVE_ALL_MESSAGES."""

    def collect(engine):
        from langchain_core.messages import HumanMessage, RemoveMessage

        def make_graph(node):
            if engine == "lg":
                from typing import Annotated

                from langgraph.graph.message import add_messages

                graph = LgStateGraph(
                    TypedDict("S", {"messages": Annotated[list, add_messages]}, total=False)
                )
                graph.add_node("n", node)
                graph.add_edge(START, "n")
                graph.add_edge("n", END)
            else:
                graph = rs.StateGraph({"messages": "add_messages"})
                graph.add_node("n", node)
                graph.add_edge(rs.START, "n")
                graph.add_edge("n", rs.END)
            return graph.compile()

        start = {"messages": [HumanMessage("a", id="1"), HumanMessage("b", id="2")]}
        readd = make_graph(
            lambda state: {
                "messages": [
                    RemoveMessage(id="1"),
                    HumanMessage("a2", id="1"),
                ]
            }
        ).invoke(start)
        twice = make_graph(
            lambda state: {"messages": [RemoveMessage(id="1"), RemoveMessage(id="1")]}
        ).invoke(start)
        clear = make_graph(
            lambda state: {
                "messages": [RemoveMessage(id="__remove_all__"), HumanMessage("fresh", id="f")]
            }
        ).invoke(start)
        return {
            "readd": [(m.content, m.id) for m in readd["messages"]],
            "twice": [(m.content, m.id) for m in twice["messages"]],
            "clear": [(m.content, m.id) for m in clear["messages"]],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "message_mutation",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_remove_message_scenario() -> list[dict]:
    """`RemoveMessage` deletes by id and rejects unknown ids, like LangGraph."""

    def collect(engine):
        from langchain_core.messages import HumanMessage, RemoveMessage

        def add(state):
            return {"messages": [HumanMessage("a"), HumanMessage("b")]}

        def drop(state):
            return {"messages": [RemoveMessage(id=state["messages"][0].id)]}

        def drop_missing(state):
            return {"messages": [RemoveMessage(id="nope")]}

        if engine == "lg":
            from typing import Annotated

            from langgraph.graph.message import add_messages

            graph = LgStateGraph(
                TypedDict("S", {"messages": Annotated[list, add_messages]}, total=False)
            )
        else:
            graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("add", add)
        graph.add_node("drop", drop)
        if engine == "lg":
            graph.add_edge(START, "add")
            graph.add_edge("add", "drop")
            graph.add_edge("drop", END)
        else:
            graph.add_edge(rs.START, "add")
            graph.add_edge("add", "drop")
            graph.add_edge("drop", rs.END)
        after_drop = [m.content for m in graph.compile().invoke({"messages": []})["messages"]]

        if engine == "lg":
            missing_graph = LgStateGraph(
                TypedDict("S", {"messages": Annotated[list, add_messages]}, total=False)
            )
        else:
            missing_graph = rs.StateGraph({"messages": "add_messages"})
        missing_graph.add_node("drop", drop_missing)
        if engine == "lg":
            missing_graph.add_edge(START, "drop")
            missing_graph.add_edge("drop", END)
        else:
            missing_graph.add_edge(rs.START, "drop")
            missing_graph.add_edge("drop", rs.END)
        try:
            missing_graph.compile().invoke({"messages": [HumanMessage("a")]})
            missing = None
        except BaseException as exc:
            missing = [type(exc).__name__, str(exc)]
        return {"after_drop": after_drop, "missing": missing}

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "remove_message",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_single_mode_list_scenario() -> list[dict]:
    """A one-entry `stream_mode` list keeps the `(mode, payload)` wrapper."""

    def collect(engine):
        if engine == "lg":
            graph = LgStateGraph(TypedDict("S", {"value": int}, total=False))
        else:
            graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda s: {"value": 1})
        if engine == "lg":
            graph.add_edge(START, "a")
            graph.add_edge("a", END)
        else:
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", rs.END)
        app = graph.compile()
        listed = list(app.stream({"value": 0}, stream_mode=["updates"]))
        scalar = list(app.stream({"value": 0}, stream_mode="updates"))
        return {
            "listed": [[mode, payload] for mode, payload in listed],
            "scalar": scalar,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "single_mode_list",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_task_result_scenario() -> list[dict]:
    """`PregelTask.result` carries each node's own writes."""

    def collect(engine):
        import operator
        from typing import Annotated

        if engine == "lg":
            from langgraph.checkpoint.memory import InMemorySaver

            state = TypedDict("S", {"seen": Annotated[list, operator.add]}, total=False)
            graph = LgStateGraph(state)
        else:
            InMemorySaver = rs.InMemorySaver
            graph = rs.StateGraph({"seen": "append"})
        graph.add_node("a", lambda s: {"seen": ["a"]})
        graph.add_node("b", lambda s: {"seen": ["b"]})
        if engine == "lg":
            graph.add_edge(START, "a")
            graph.add_edge(START, "b")
            graph.add_edge("a", END)
            graph.add_edge("b", END)
        else:
            graph.add_edge(rs.START, "a")
            graph.add_edge(rs.START, "b")
            graph.add_edge("a", rs.END)
            graph.add_edge("b", rs.END)
        app = graph.compile(checkpointer=InMemorySaver())
        config = {"configurable": {"thread_id": "task-result"}}
        app.invoke({"seen": []}, config)
        rows = list(app.get_state_history(config))
        scheduled = [row for row in rows if len(row.tasks) == 2]
        results = (
            {task.name: task.result for task in scheduled[0].tasks} if scheduled else {}
        )
        return {"results": {name: results[name] for name in sorted(results)}}

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "task_result",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_incremental_stream_scenario() -> list[dict]:
    """`stream(updates)` delivers each superstep's chunk as it finishes."""

    def collect(engine):
        import time

        def slow(state):
            time.sleep(0.15)
            return {"value": state["value"] + 1}

        if engine == "lg":
            graph = LgStateGraph(TypedDict("S", {"value": int}, total=False))
        else:
            graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("x", slow)
        graph.add_node("y", slow)
        if engine == "lg":
            graph.add_edge(START, "x")
            graph.add_edge("x", "y")
            graph.add_edge("y", END)
        else:
            graph.add_edge(rs.START, "x")
            graph.add_edge("x", "y")
            graph.add_edge("y", rs.END)
        app = graph.compile()
        started = time.perf_counter()
        stamps = []
        chunks = []
        for chunk in app.stream({"value": 0}, stream_mode="updates"):
            stamps.append(time.perf_counter() - started)
            chunks.append(list(chunk)[0])
        # Whether the first chunk arrives before the run ends (incremental delivery).
        return {
            "nodes": chunks,
            "incremental": len(stamps) == 2 and stamps[0] < stamps[1] - 0.05,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "incremental_stream",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_message_ids_scenario() -> list[dict]:
    """`add_messages` dedupes by id, so echoing the current list does not duplicate it."""

    class LgState(TypedDict, total=False):
        messages: list

    def collect(engine):
        from langchain_core.messages import HumanMessage

        def echo(state):
            return {"messages": state["messages"] + [HumanMessage("new")]}

        if engine == "lg":
            from typing import Annotated

            from langgraph.graph.message import add_messages

            state = dict(LgState.__annotations__)
            graph = LgStateGraph(
                TypedDict("S", {"messages": Annotated[list, add_messages]}, total=False)
            )
        else:
            graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("e", echo)
        if engine == "lg":
            graph.add_edge(START, "e")
            graph.add_edge("e", END)
        else:
            graph.add_edge(rs.START, "e")
            graph.add_edge("e", END)
        output = graph.compile().invoke({"messages": [HumanMessage("hi")]})
        return {
            "contents": [message.content for message in output["messages"]],
            "ids_present": all(message.id for message in output["messages"]),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "message_ids",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_audit_regressions_scenario() -> list[dict]:
    """Defaults the audit flagged: tools_condition routing, stream default, retry default."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        from langchain_core.messages import AIMessage

        if engine == "lg":
            from langgraph.prebuilt import tools_condition

            condition = tools_condition
            graph = LgStateGraph(LgState)
        else:
            condition = rs.prebuilt.tools_condition
            graph = rs.StateGraph({"value": "last_value"})
        call = [{"name": "t", "args": {}, "id": "1", "type": "tool_call"}]
        routing = [
            condition({"messages": [AIMessage("", tool_calls=call)]}),
            condition({"messages": [AIMessage("hi")]}),
        ]
        graph.add_node("a", lambda state: {"value": 1})
        if engine == "lg":
            graph.add_edge(START, "a")
            graph.add_edge("a", END)
        else:
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", END)
        chunks = list(graph.compile().stream({"value": 0}))

        attempts = []

        def boom(state):
            attempts.append(1)
            raise ValueError("bad")

        if engine == "lg":
            from langgraph.types import RetryPolicy

            retry = RetryPolicy
            retry_graph = LgStateGraph(LgState)
        else:
            retry = rs.RetryPolicy
            retry_graph = rs.StateGraph({"value": "last_value"})
        retry_graph.add_node("n", boom, retry_policy=retry())
        if engine == "lg":
            retry_graph.add_edge(START, "n")
            retry_graph.add_edge("n", END)
        else:
            retry_graph.add_edge(rs.START, "n")
            retry_graph.add_edge("n", END)
        try:
            retry_graph.compile().invoke({"value": 0})
        except BaseException:
            pass
        return {"routing": routing, "stream": chunks, "retry_attempts": len(attempts)}

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "audit_regressions",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_delta_history_scenario() -> list[dict]:
    """Delta history keeps the channel's value reachable (as seed or as writes)."""

    class LgState(TypedDict, total=False):
        value: int
        log: list

    def collect(engine):
        if engine == "lg":
            from langgraph.checkpoint.memory import InMemorySaver

            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"log": ["b"]})
            graph.add_edge(START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", END)
            saver = InMemorySaver()
        else:
            graph = rs.StateGraph({"value": "last_value", "log": "last_value"})
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"log": ["b"]})
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", rs.END)
            saver = rs.InMemorySaver()
        app = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "delta"}}
        app.invoke({"value": 0, "log": []}, config)
        latest = saver.get_tuple(config)
        history = saver.get_delta_channel_history(
            config=latest.config, channels=["value", "log"]
        )

        def final_state(channel):
            """Apply the writes over the seed, which is what a reader reconstructs."""
            entry = history[channel]
            result = entry["seed"]
            for _task, _name, value in entry["writes"]:
                result = value
            return result

        return {
            "channels": sorted(history),
            "keys": sorted(history["value"]),
            "value": final_state("value"),
            "log": final_state("log"),
            "empty": saver.get_delta_channel_history(config=latest.config, channels=[]),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "delta_history",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_store_item_scenario() -> list[dict]:
    """Store items have LangGraph's type, namespace shape and UTC timestamps."""

    def collect(engine):
        from datetime import timezone

        if engine == "lg":
            from langgraph.store.memory import InMemoryStore

            store = InMemoryStore()
        else:
            store = rs.InMemoryStore()
        store.put(("n", "sub"), "k", {"v": 1})
        item = store.get(("n", "sub"), "k")
        payload = item.dict()
        payload.pop("created_at")
        payload.pop("updated_at")
        return {
            "type": type(item).__name__,
            "namespace": list(item.namespace),
            "namespace_is_tuple": isinstance(item.namespace, tuple),
            "created_tz": str(item.created_at.tzinfo),
            "utc": item.created_at.tzinfo == timezone.utc,
            "dict": payload,
            "search_type": type(store.search(("n",))[0]).__name__,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "store_item",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_unknown_channel_scenario() -> list[dict]:
    """Keys the state does not declare are ignored, like LangGraph."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("clean", lambda state: {"value": 1})
            graph.add_node("noisy", lambda state: {"value": 2, "typo": 5})
            graph.add_edge(START, "clean")
            graph.add_edge("clean", "noisy")
            graph.add_edge("noisy", END)
        else:
            graph = rs.StateGraph(LgState)
            graph.add_node("clean", lambda state: {"value": 1})
            graph.add_node("noisy", lambda state: {"value": 2, "typo": 5})
            graph.add_edge(rs.START, "clean")
            graph.add_edge("clean", "noisy")
            graph.add_edge("noisy", rs.END)
        app = graph.compile()
        return {
            "with_unknown_input": dict(app.invoke({"value": 0, "typo": 9})),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "unknown_channels",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_python_state_scenario() -> list[dict]:
    """State may hold arbitrary Python objects (LangGraph keeps them by reference)."""

    class LgState(TypedDict, total=False):
        point: object
        tag: object

    def collect(engine):
        from dataclasses import dataclass

        @dataclass
        class Point:
            x: int

        def node(state):
            return {"tag": frozenset({"a"})}

        if engine == "lg":
            graph = LgStateGraph(LgState)
        else:
            graph = rs.StateGraph({"point": "last_value", "tag": "last_value"})
        graph.add_node("n", node)
        if engine == "lg":
            graph.add_edge(START, "n")
            graph.add_edge("n", END)
        else:
            graph.add_edge(rs.START, "n")
            graph.add_edge("n", rs.END)
        out = graph.compile().invoke({"point": Point(3), "tag": None})
        return {
            "point": [type(out["point"]).__name__, repr(out["point"])],
            "tag": [type(out["tag"]).__name__, sorted(out["tag"])],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "python_state",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_context_schema_scenario() -> list[dict]:
    """`context_schema` on the builder and the object handed to `Runtime.context`."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        from dataclasses import dataclass

        @dataclass
        class Ctx:
            user: str

        seen: dict = {}

        if engine == "lg":
            from langgraph.runtime import Runtime as RuntimeType

            def node(state, runtime: RuntimeType):
                seen["context"] = runtime.context
                return {"value": 1}

            graph = LgStateGraph(LgState, context_schema=Ctx)
        else:
            from langgraph_rs.runtime import Runtime as RuntimeType

            def node(state, runtime: RuntimeType):
                seen["context"] = runtime.context
                return {"value": 1}

            graph = rs.StateGraph({"value": "last_value"}, context_schema=Ctx)
        action = node
        graph.add_node("n", action)
        if engine == "lg":
            graph.add_edge(START, "n")
            graph.add_edge("n", END)
        else:
            graph.add_edge(rs.START, "n")
            graph.add_edge("n", rs.END)
        app = graph.compile()
        result = dict(app.invoke({"value": 0}, context=Ctx(user="ann")))
        context = seen.get("context")
        return {
            "result": result,
            "context": repr(context),
            "context_schema": app.get_context_jsonschema(),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "context_schema",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_drawing_scenario() -> list[dict]:
    """`get_graph()` edges and mermaid output follow declaration order."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"value": 2})
            graph.add_edge(START, "a")
            graph.add_conditional_edges("a", lambda state: "b", ["b"])
            graph.add_edge("b", END)
        else:
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_node("b", lambda state: {"value": 2})
            graph.add_edge(rs.START, "a")
            graph.add_conditional_edges("a", lambda state: "b", ["b"])
            graph.add_edge("b", rs.END)
        drawn = graph.compile().get_graph()
        return {
            "edges": [
                (edge.source, edge.target, edge.conditional) for edge in drawn.edges
            ],
            "mermaid": drawn.draw_mermaid(),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "drawing",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_no_checkpointer_scenario() -> list[dict]:
    """A thread id without a checkpointer is ignored; `Command` fields are readable."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        command_cls = LgCommand if engine == "lg" else rs.Command
        command = command_cls(resume=1, update={"a": 2}, goto="x")
        result = {
            "command_attrs": sorted(
                name for name in dir(command) if not name.startswith("_")
            ),
            "command_values": [
                command.resume,
                dict(command.update),
                command.goto,
                command.graph,
            ],
        }
        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_edge(START, "a")
            graph.add_edge("a", END)
            app = graph.compile()
        else:
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("a", lambda state: {"value": 1})
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", rs.END)
            app = graph.compile()
        config = {"configurable": {"thread_id": "no-saver"}}
        result["invoke"] = dict(app.invoke({"value": 0}, config))
        try:
            app.get_state(config)
            result["get_state"] = None
        except BaseException as exc:
            result["get_state"] = [type(exc).__name__, str(exc)]
        return result

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "no_checkpointer",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_deprecation_scenario() -> list[dict]:
    """Deprecated helpers warn with LangGraph's category and wording."""

    def collect(engine):
        import warnings
        from langchain_core.tools import tool

        @tool
        def t(a: int) -> int:
            """T."""
            return a

        if engine == "lg":
            from langgraph.graph import MessageGraph as Builder
            from langgraph.prebuilt import ValidationNode as Validator
        else:
            from langgraph_rs.graph.message import MessageGraph as Builder
            from langgraph_rs.prebuilt import ValidationNode as Validator

        results = {}
        for label, build in (
            ("validation_node", lambda: Validator([t])),
            ("message_graph", lambda: Builder()),
        ):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                build()
            results[label] = [
                (type(item.message).__name__, str(item.message)) for item in caught
            ]
        return results

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "deprecations",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_validation_error_scenario() -> list[dict]:
    """Graph-construction problems raise `ValueError` with the same wording."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        def build(kind):
            if engine == "lg":
                graph = LgStateGraph(LgState)
            else:
                graph = rs.StateGraph({"value": "last_value"})
            start, end = (START, END) if engine == "lg" else (rs.START, rs.END)
            try:
                if kind == "no_entry":
                    graph.add_node("a", lambda state: {})
                    graph.add_edge("a", end)
                elif kind == "unknown_target":
                    graph.add_node("a", lambda state: {})
                    graph.add_edge(start, "b")
                elif kind == "unknown_branch":
                    graph.add_node("a", lambda state: {})
                    graph.add_edge(start, "a")
                    graph.add_conditional_edges("a", lambda state: "missing", ["other"])
                elif kind == "duplicate":
                    graph.add_node("a", lambda state: {})
                    graph.add_node("a", lambda state: {})
                graph.compile()
                return {"kind": kind, "error": None}
            except BaseException as exc:
                return {"kind": kind, "error": type(exc).__name__, "message": str(exc)}

        return [
            build(kind)
            for kind in ("no_entry", "unknown_target", "unknown_branch", "duplicate")
        ]

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "validation_errors",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_tool_runtime_scenario() -> list[dict]:
    """A `runtime: ToolRuntime` parameter is hidden from the schema and injected filled."""

    def collect(engine):
        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool

        if engine == "lg":
            from langgraph.prebuilt import ToolRuntime as RuntimeType
        else:
            from langgraph_rs.prebuilt import ToolRuntime as RuntimeType

        # `parity.py` uses postponed annotations, so the runtime class is attached directly
        # instead of by name.
        def _inspect(query, runtime):
            """Read the runtime."""
            return (
                f"state={sorted(runtime.state)}"
                f"|cfg={bool(runtime.config)}"
                f"|writer={runtime.stream_writer is not None}"
            )

        _inspect.__annotations__ = {"query": str, "runtime": RuntimeType, "return": str}
        _inspect.__name__ = "inspect_runtime"
        inspect_runtime = tool(_inspect)

        ai = AIMessage(
            content="",
            tool_calls=[
                {"name": "inspect_runtime", "args": {"query": "x"}, "id": "c1", "type": "tool_call"}
            ],
        )
        if engine == "lg":
            class LgState(TypedDict):
                messages: Annotated[list, add_messages]

            graph = LgStateGraph(LgState)
            graph.add_node("tools", LgToolNode([inspect_runtime]))
            graph.add_edge(START, "tools")
            graph.add_edge("tools", END)
        else:
            graph = rs.StateGraph({"messages": "add_messages"})
            graph.add_node("tools", rs.prebuilt.ToolNode([inspect_runtime]))
            graph.set_entry_point("tools")
            graph.set_finish_point("tools")
        out = graph.compile().invoke({"messages": [ai]})
        last = out["messages"][-1]
        return {
            "schema": sorted(inspect_runtime.tool_call_schema.model_json_schema()["properties"]),
            "content": last.get("content") if isinstance(last, dict) else last.content,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "tool_runtime",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_subgraph_debug_scenario() -> list[dict]:
    """`stream_mode="debug", subgraphs=True` yields `(namespace, debug record)` pairs."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        if engine == "lg":
            child = LgStateGraph(LgState)
            child.add_node("c", lambda state: {"value": 1})
            child.add_edge(START, "c")
            child.add_edge("c", END)
            parent = LgStateGraph(LgState)
            parent.add_node("sub", child.compile())
            parent.add_edge(START, "sub")
            parent.add_edge("sub", END)
            app = parent.compile()
        else:
            child = rs.StateGraph({"value": "last_value"})
            child.add_node("c", lambda state: {"value": 1})
            child.add_edge(rs.START, "c")
            child.add_edge("c", rs.END)
            parent = rs.StateGraph({"value": "last_value"})
            parent.add_node("sub", child.compile())
            parent.add_edge(rs.START, "sub")
            parent.add_edge("sub", rs.END)
            app = parent.compile()
        chunks = list(app.stream({"value": 0}, stream_mode="debug", subgraphs=True))
        return {
            "kinds": [
                (len(namespace), chunk.get("type")) for namespace, chunk in chunks
            ],
            "keys": sorted(sorted(chunk) for _, chunk in chunks)[0],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "subgraph_debug",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_retry_on_scenario() -> list[dict]:
    """`RetryPolicy(retry_on=...)` accepts callables, types and sequences."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        attempts = []

        def boom(state):
            attempts.append(1)
            raise ValueError("kaboom")

        def build(policy):
            attempts.clear()
            if engine == "lg":
                graph = LgStateGraph(LgState)
                graph.add_node("b", boom, retry_policy=policy)
                graph.add_edge(START, "b")
                graph.add_edge("b", END)
            else:
                graph = rs.StateGraph({"value": "last_value"})
                graph.add_node("b", boom, retry_policy=policy)
                graph.add_edge(rs.START, "b")
                graph.add_edge("b", rs.END)
            try:
                graph.compile().invoke({"value": 0})
            except BaseException:
                pass
            return len(attempts)

        policy_cls = LgRetryPolicy if engine == "lg" else rs.RetryPolicy
        return {
            "callable_true": build(
                policy_cls(max_attempts=3, retry_on=lambda exc: isinstance(exc, ValueError))
            ),
            "callable_false": build(policy_cls(max_attempts=3, retry_on=lambda exc: False)),
            "type": build(policy_cls(max_attempts=3, retry_on=ValueError)),
            "type_miss": build(policy_cls(max_attempts=3, retry_on=KeyError)),
            "sequence": build(policy_cls(max_attempts=3, retry_on=[ValueError, KeyError])),
            "repr_type": repr(policy_cls(retry_on=ValueError)),
            "repr_sequence": repr(policy_cls(retry_on=[ValueError, KeyError])),
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "retry_on",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            # Benchmarking the retry loop itself would replay the backoff sleeps; measure the
            # policy construction instead.
            "bench": {
                "rs": measure(lambda: rs.RetryPolicy(max_attempts=3, retry_on=lambda exc: True)),
                "lg": measure(lambda: LgRetryPolicy(max_attempts=3, retry_on=lambda exc: True)),
            },
        }
    ]


def run_saver_surface_scenario() -> list[dict]:
    """`BaseCheckpointSaver` surface: `get`, delta history, config specs, unsupported calls."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        if engine == "lg":
            saver = LgInMemorySaver()
            graph = LgStateGraph(LgState)
            graph.add_node("a", lambda state: {"value": (state.get("value") or 0) + 1})
            graph.add_edge(START, "a")
            graph.add_edge("a", END)
        else:
            saver = rs.InMemorySaver()
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("a", lambda state: {"value": (state.get("value") or 0) + 1})
            graph.add_edge(rs.START, "a")
            graph.add_edge("a", rs.END)
        app = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "surface"}}
        app.invoke({"value": 0}, config)
        checkpoint = saver.get(config)
        history = saver.get_delta_channel_history(config=config, channels=["value"])
        unsupported = {}
        for name, argument in (("prune", ["surface"]), ("delete_for_runs", ["run"])):
            try:
                getattr(saver, name)(argument)
                unsupported[name] = "ok"
            except NotImplementedError:
                unsupported[name] = "NotImplementedError"
        return {
            "get_is_dict": isinstance(checkpoint, dict),
            "get_keys": sorted(checkpoint) if isinstance(checkpoint, dict) else None,
            "history_channels": sorted(history),
            "history_keys": sorted(history["value"]),
            "history_seed": history["value"]["seed"],
            "config_specs": list(saver.config_specs),
            "serde": type(saver.serde).__name__,
            "unsupported": unsupported,
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "saver_surface_2",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_message_objects_scenario() -> list[dict]:
    """`add_messages` channels hold LangChain message objects, not dictionaries."""

    class LgState(TypedDict):
        messages: Annotated[list, add_messages]

    def lg_run():
        from langchain_core.messages import AIMessage

        def node(state):
            last = state["messages"][-1]
            # Attribute access is how LangGraph node code reads messages.
            assert last.content == "hi"
            return {"messages": [AIMessage(content="hello", id="m2")]}

        graph = LgStateGraph(LgState)
        graph.add_node("n", node)
        graph.add_edge(START, "n")
        graph.add_edge("n", END)
        out = graph.compile().invoke({"messages": [{"role": "user", "content": "hi"}]})
        return {
            "types": [type(message).__name__ for message in out["messages"]],
            "contents": [message.content for message in out["messages"]],
            "roles": [message.type for message in out["messages"]],
        }

    def rs_run():
        from langchain_core.messages import AIMessage

        def node(state):
            last = state["messages"][-1]
            assert last.content == "hi"
            return {"messages": [AIMessage(content="hello", id="m2")]}

        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("n", node)
        graph.add_edge(rs.START, "n")
        graph.add_edge("n", rs.END)
        out = graph.compile().invoke({"messages": [{"role": "user", "content": "hi"}]})
        return {
            "types": [type(message).__name__ for message in out["messages"]],
            "contents": [message.content for message in out["messages"]],
            "roles": [message.type for message in out["messages"]],
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "message_objects",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_react_helper_scenario() -> list[dict]:
    """`create_react_agent` runs the same agent/tools loop on both engines."""

    def build(engine):
        from langchain_core.language_models.chat_models import BaseChatModel
        from langchain_core.messages import AIMessage
        from langchain_core.outputs import ChatGeneration, ChatResult
        from langchain_core.tools import tool

        class Stub(BaseChatModel):
            replies: list
            index: int = 0

            @property
            def _llm_type(self):
                return "stub"

            def bind_tools(self, tools, **kwargs):
                return self

            def _generate(self, messages, stop=None, run_manager=None, **kwargs):
                reply = self.replies[min(self.index, len(self.replies) - 1)]
                self.index += 1
                return ChatResult(generations=[ChatGeneration(message=reply)])

        @tool
        def add(a: int, b: int) -> int:
            """Add."""
            return a + b

        model = Stub(
            replies=[
                AIMessage(
                    content="",
                    tool_calls=[
                        {"name": "add", "args": {"a": 1, "b": 2}, "id": "c1", "type": "tool_call"}
                    ],
                ),
                AIMessage(content="3"),
            ]
        )
        helper = LgCreateReactAgent if engine == "lg" else rs.prebuilt.create_react_agent
        return helper(model, [add])

    def collect(engine):
        agent = build(engine)
        out = agent.invoke({"messages": [{"role": "user", "content": "1+2?"}]})
        return {
            "nodes": sorted(agent.get_graph().nodes),
            "length": len(out["messages"]),
            "tool_contents": [
                message.get("content")
                if isinstance(message, dict)
                else message.content
                for message in out["messages"][1:]
                if (message.get("role") if isinstance(message, dict) else message.type) == "tool"
            ],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "react_helper",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_get_config_scenario() -> list[dict]:
    """`get_config()` inside a node reports the caller's tags and metadata."""

    class LgState(TypedDict, total=False):
        value: int

    def collect(engine):
        seen = {}

        def node(state):
            if engine == "lg":
                from langgraph.config import get_config

                config = get_config()
            else:
                from langgraph_rs.config import get_config

                config = get_config()
            metadata = dict(config.get("metadata") or {})
            # Both engines report tuples; normalise so the comparison is JSON-safe.
            for key in ("langgraph_path", "langgraph_triggers"):
                if key in metadata:
                    metadata[key] = list(metadata[key])
            # The checkpoint namespace embeds a uuid; compare only its `<node>:` prefix.
            if "langgraph_checkpoint_ns" in metadata:
                metadata["langgraph_checkpoint_ns"] = metadata["langgraph_checkpoint_ns"].split(
                    ":"
                )[0]
            seen.update(
                {
                    "keys": sorted(config),
                    "thread": (config.get("configurable") or {}).get("thread_id"),
                    "tags": config.get("tags"),
                    "metadata": metadata,
                }
            )
            return {"value": 1}

        if engine == "lg":
            graph = LgStateGraph(LgState)
            graph.add_node("n", node)
            graph.add_edge(START, "n")
            graph.add_edge("n", END)
            app = graph.compile(checkpointer=LgInMemorySaver())
        else:
            graph = rs.StateGraph({"value": "last_value"})
            graph.add_node("n", node)
            graph.add_edge(rs.START, "n")
            graph.add_edge("n", rs.END)
            app = graph.compile(checkpointer=rs.InMemorySaver())
        app.invoke(
            {"value": 0},
            {"configurable": {"thread_id": "cfg"}, "tags": ["t1"], "metadata": {"m": 1}},
        )
        return seen

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "get_config",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_failed_task_scenario() -> list[dict]:
    """After a failed run, `snapshot.tasks[i].error` describes the exception."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        def ok(state):
            return {"value": 1}

        def boom(state):
            raise ValueError("kaboom")

        graph = LgStateGraph(LgState)
        graph.add_node("a", ok)
        graph.add_node("b", boom)
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        app = graph.compile(checkpointer=LgInMemorySaver())
        config = {"configurable": {"thread_id": "failed-lg"}}
        try:
            app.invoke({"value": 0}, config)
        except BaseException:
            pass
        snapshot = app.get_state(config)
        return {
            "values": dict(snapshot.values),
            "next": list(snapshot.next),
            "tasks": [(task.name, task.error) for task in snapshot.tasks],
            "steps": [item.metadata.get("step") for item in app.get_state_history(config)],
        }

    def rs_run():
        def ok(state):
            return {"value": 1}

        def boom(state):
            raise ValueError("kaboom")

        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", ok)
        graph.add_node("b", boom)
        graph.add_edge(rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", rs.END)
        app = graph.compile(checkpointer=rs.InMemorySaver())
        config = {"configurable": {"thread_id": "failed-rs"}}
        try:
            app.invoke({"value": 0}, config)
        except BaseException:
            pass
        snapshot = app.get_state(config)
        return {
            "values": dict(snapshot.values),
            "next": list(snapshot.next),
            "tasks": [(task.name, task.error) for task in snapshot.tasks],
            "steps": [item.metadata.get("step") for item in app.get_state_history(config)],
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "failed_task",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_node_exception_scenario() -> list[dict]:
    """A failing node re-raises its original exception type and message."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        def boom(state):
            raise ValueError("kaboom")

        graph = LgStateGraph(LgState)
        graph.add_node("b", boom)
        graph.add_edge(START, "b")
        graph.add_edge("b", END)
        try:
            graph.compile().invoke({"value": 0})
            return None
        except BaseException as exc:
            return {"type": type(exc).__name__, "message": str(exc)}

    def rs_run():
        def boom(state):
            raise ValueError("kaboom")

        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("b", boom)
        graph.add_edge(rs.START, "b")
        graph.add_edge("b", rs.END)
        try:
            graph.compile().invoke({"value": 0})
            return None
        except BaseException as exc:
            return {"type": type(exc).__name__, "message": str(exc)}

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "node_exception",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_tool_interrupt_scenario() -> list[dict]:
    """`interrupt()` inside a tool pauses and resumes the graph."""

    class LgState(TypedDict):
        messages: Annotated[list, add_messages]

    def build(engine):
        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool

        if engine == "lg":
            @tool
            def ask(reason: str) -> str:
                """Ask the user."""
                answer = lg_interrupt({"question": reason})
                return f"answer={answer}"

            def agent(state):
                last = state["messages"][-1]
                if getattr(last, "type", None) == "tool":
                    return {"messages": [AIMessage(content="done")]}
                return {
                    "messages": [
                        AIMessage(
                            content="",
                            tool_calls=[
                                {"name": "ask", "args": {"reason": "why?"}, "id": "c1",
                                 "type": "tool_call"}
                            ],
                        )
                    ]
                }

            graph = LgStateGraph(LgState)
            graph.add_node("agent", agent)
            graph.add_node("tools", LgToolNode([ask]))
            graph.add_edge(START, "agent")
            graph.add_conditional_edges(
                "agent",
                lambda s: "tools" if getattr(s["messages"][-1], "tool_calls", None) else END,
            )
            graph.add_edge("tools", "agent")
            return graph.compile(checkpointer=LgInMemorySaver())

        @tool
        def ask(reason: str) -> str:
            """Ask the user."""
            answer = rs.interrupt({"question": reason})
            return f"answer={answer}"

        def agent(state):
            last = state["messages"][-1]
            role = (
                last.get("role") if isinstance(last, dict) else getattr(last, "type", None)
            )
            if role == "tool":
                return {"messages": [AIMessage(content="done")]}
            return {
                "messages": [
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "ask", "args": {"reason": "why?"}, "id": "c1",
                             "type": "tool_call"}
                        ],
                    )
                ]
            }

        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("agent", agent)
        graph.add_node("tools", rs.prebuilt.ToolNode([ask]))
        graph.add_edge(rs.START, "agent")
        graph.add_conditional_edges(
            "agent",
            lambda s: "tools"
            if (
                s["messages"][-1].get("tool_calls")
                if isinstance(s["messages"][-1], dict)
                else getattr(s["messages"][-1], "tool_calls", None)
            )
            else rs.END,
        )
        graph.add_edge("tools", "agent")
        return graph.compile(checkpointer=rs.InMemorySaver())

    def collect(engine):
        app = build(engine)
        config = {"configurable": {"thread_id": f"tool-int-{engine}"}}
        paused = app.invoke({"messages": [{"role": "user", "content": "go"}]}, config)
        resume = (
            LgCommand(resume="yes") if engine == "lg" else rs.Command(resume="yes")
        )
        resumed = app.invoke(resume, config)
        contents = [
            message.get("content") if isinstance(message, dict) else message.content
            for message in resumed["messages"]
        ]
        return {
            "interrupts": [item.value for item in paused.get("__interrupt__", ())],
            "tail": contents[-2:],
        }

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "tool_interrupt",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_defer_scenario() -> list[dict]:
    """`add_node(defer=True)` runs after regular tasks and may have outgoing edges."""

    class LgState(TypedDict, total=False):
        log: list
        value: int

    def lg_run():
        graph = LgStateGraph(_DeferState)
        graph.add_node("d", lambda state: {"value": 1}, defer=True)
        graph.add_node("e", lambda state: {"log": ["e"]})
        graph.add_edge(START, "d")
        graph.add_edge(START, "e")
        graph.add_edge("d", END)
        graph.add_edge("e", END)
        return dict(graph.compile().invoke({"log": [], "value": 0}))

    def rs_run():
        graph = rs.StateGraph({"log": "append", "value": "last_value"})
        graph.add_node("d", lambda state: {"value": 1}, defer=True)
        graph.add_node("e", lambda state: {"log": ["e"]})
        graph.add_edge(rs.START, "d")
        graph.add_edge(rs.START, "e")
        graph.add_edge("d", rs.END)
        graph.add_edge("e", rs.END)
        return dict(graph.compile().invoke({"log": [], "value": 0}))

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "defer",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_checkpoint_history_scenario() -> list[dict]:
    """`get_state_history` entries: step, source, values and next for a plain run."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        app = graph.compile(checkpointer=LgInMemorySaver())
        config = {"configurable": {"thread_id": "history-lg"}}
        app.invoke({"value": 0}, config)
        return [
            {
                "step": item.metadata.get("step"),
                "source": item.metadata.get("source"),
                "values": dict(item.values),
                "next": list(item.next),
            }
            for item in app.get_state_history(config)
        ]

    def rs_run():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", rs.END)
        app = graph.compile(checkpointer=rs.InMemorySaver())
        config = {"configurable": {"thread_id": "history-rs"}}
        app.invoke({"value": 0}, config)
        return [
            {
                "step": item.metadata.get("step"),
                "source": item.metadata.get("source"),
                "values": dict(item.values),
                "next": list(item.next),
            }
            for item in app.get_state_history(config)
        ]

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "checkpoint_history",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_error_types_scenario() -> list[dict]:
    """Conflicting writes raise `InvalidUpdateError`, and a `Command` on a fresh thread starts."""

    class LgState(TypedDict, total=False):
        value: int
        seen: dict

    def lg_run():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(START, "a")
        graph.add_edge(START, "b")
        graph.add_edge("a", END)
        graph.add_edge("b", END)
        try:
            graph.compile().invoke({"value": 0})
            error = None
        except BaseException as exc:
            error = type(exc).__name__
        runner = LgStateGraph(LgState)
        runner.add_node("n", lambda state: {"value": 1, "seen": dict(state)})
        runner.add_edge(START, "n")
        runner.add_edge("n", END)
        app = runner.compile(checkpointer=LgInMemorySaver())
        fresh = app.invoke(LgCommand(resume=5), {"configurable": {"thread_id": "err-lg"}})
        return {"error": error, "fresh": dict(fresh)}

    def rs_run():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(rs.START, "a")
        graph.add_edge(rs.START, "b")
        graph.add_edge("a", rs.END)
        graph.add_edge("b", rs.END)
        try:
            graph.compile().invoke({"value": 0})
            error = None
        except BaseException as exc:
            error = type(exc).__name__
        runner = rs.StateGraph({"value": "last_value", "seen": "last_value"})
        runner.add_node("n", lambda state: {"value": 1, "seen": dict(state)})
        runner.add_edge(rs.START, "n")
        runner.add_edge("n", rs.END)
        app = runner.compile(checkpointer=rs.InMemorySaver())
        fresh = app.invoke(rs.Command(resume=5), {"configurable": {"thread_id": "err-rs"}})
        return {"error": error, "fresh": dict(fresh)}

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "error_types",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_saver_surface_scenario() -> list[dict]:
    """The checkpointer exposes LangGraph's sync and async surface."""

    names = (
        "get_tuple",
        "list",
        "delete_thread",
        "get_next_version",
        "copy_thread",
        "aget_tuple",
        "alist",
        "adelete_thread",
        "aput",
        "aput_writes",
        "acopy_thread",
    )

    def collect(saver):
        return {name: hasattr(saver, name) for name in names}

    lg_value = collect(LgInMemorySaver())
    rs_value = collect(rs.checkpoint.memory.InMemorySaver())
    return [
        {
            "scenario": "saver_surface",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs.checkpoint.memory.InMemorySaver()),
                "lg": measure(lambda: LgInMemorySaver()),
            },
        }
    ]


def run_store_surface_scenario() -> list[dict]:
    """`InMemoryStore` batch/async surface and item types match LangGraph."""

    def lg_run():
        import asyncio

        store = LgInMemoryStore()
        store.put(("a",), "k", {"v": 1})
        results = store.batch(
            [
                LgGetOp(namespace=("a",), key="k"),
                LgPutOp(namespace=("b",), key="k2", value={"v": 2}),
                LgSearchOp(namespace_prefix=("a",)),
                LgListNamespacesOp(),
            ]
        )
        item = store.get(("a",), "k")
        return {
            "batch": [
                results[0].value if results[0] is not None else None,
                results[1],
                [entry.key for entry in results[2]],
                [tuple(namespace) for namespace in results[3]],
            ],
            "namespace": list(item.namespace),
            "namespace_type": type(item.namespace).__name__,
            "created_at_type": type(item.created_at).__name__,
            "supports_ttl": store.supports_ttl,
            "async_get": asyncio.run(store.aget(("a",), "k")).value,
        }

    def rs_run():
        import asyncio

        from langgraph_rs.store.base import (
            GetOp as RsGetOp,
            ListNamespacesOp as RsListNamespacesOp,
            PutOp as RsPutOp,
            SearchOp as RsSearchOp,
        )

        store = rs.store.memory.InMemoryStore()
        store.put(("a",), "k", {"v": 1})
        results = store.batch(
            [
                RsGetOp(namespace=("a",), key="k"),
                RsPutOp(namespace=("b",), key="k2", value={"v": 2}),
                RsSearchOp(namespace_prefix=("a",)),
                RsListNamespacesOp(),
            ]
        )
        item = store.get(("a",), "k")
        return {
            "batch": [
                results[0].value if results[0] is not None else None,
                results[1],
                [entry.key for entry in results[2]],
                [tuple(namespace) for namespace in results[3]],
            ],
            "namespace": list(item.namespace),
            "namespace_type": type(item.namespace).__name__,
            "created_at_type": type(item.created_at).__name__,
            "supports_ttl": store.supports_ttl,
            "async_get": asyncio.run(store.aget(("a",), "k")).value,
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "store_surface",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_policy_surface_scenario() -> list[dict]:
    """Policy objects accept LangGraph's argument types and expose the same fields."""

    def collect(build_retry, build_cache, build_timeout, timeout_cls):
        retry = build_retry()
        cache = build_cache()
        timeout = build_timeout()
        return {
            "retry_jitter": "jitter=True" in repr(retry),
            "retry_on": "ValueError" in repr(retry),
            "cache_key_func": getattr(cache, "key_func", None) is not None,
            "cache_ttl": cache.ttl,
            "timeout_refresh_on": getattr(timeout, "refresh_on", None),
            "timeout_cls": timeout_cls,
        }

    def key(state):
        return "k"

    lg_value = collect(
        lambda: LgRetryPolicy(jitter=False, retry_on=(ValueError,)),
        lambda: LgCachePolicy(ttl=30, key_func=key),
        lambda: LgTimeoutPolicy(run_timeout=0.5),
        "lg",
    )
    rs_value = collect(
        lambda: rs.RetryPolicy(jitter=False, retry_on=(ValueError,)),
        lambda: rs.CachePolicy(ttl=30, key_func=key),
        lambda: rs.TimeoutPolicy(run_timeout=0.5),
        "rs",
    )
    lg_value["timeout_cls"] = "policy"
    rs_value["timeout_cls"] = "policy"
    return [
        {
            "scenario": "policy_surface",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs.RetryPolicy(jitter=False, retry_on=(ValueError,))),
                "lg": measure(lambda: LgRetryPolicy(jitter=False, retry_on=(ValueError,))),
            },
        }
    ]


def run_snapshot_objects_scenario() -> list[dict]:
    """`snapshot.tasks` are `PregelTask` objects and `snapshot.interrupts` are `Interrupt`s."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        def ask(state):
            return {"value": lg_interrupt("q?")}

        graph = LgStateGraph(LgState)
        graph.add_node("ask", ask)
        graph.add_edge(START, "ask")
        graph.add_edge("ask", END)
        app = graph.compile(checkpointer=LgInMemorySaver())
        config = {"configurable": {"thread_id": "objects-lg"}}
        app.invoke({"value": 0}, config)
        snapshot = app.get_state(config)
        task = snapshot.tasks[0]
        interrupt = snapshot.interrupts[0]
        return {
            "task_type": type(task).__name__,
            "task_name": task.name,
            "task_path": list(task.path),
            "interrupt_type": type(interrupt).__name__,
            "interrupt_value": interrupt.value,
        }

    def rs_run():
        def ask(state):
            return {"value": rs.interrupt("q?")}

        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("ask", ask)
        graph.add_edge(rs.START, "ask")
        graph.add_edge("ask", rs.END)
        app = graph.compile(checkpointer=rs.InMemorySaver())
        config = {"configurable": {"thread_id": "objects-rs"}}
        app.invoke({"value": 0}, config)
        snapshot = app.get_state(config)
        task = snapshot.tasks[0]
        interrupt = snapshot.interrupts[0]
        return {
            "task_type": type(task).__name__,
            "task_name": task.name,
            "task_path": list(task.path),
            "interrupt_type": type(interrupt).__name__,
            "interrupt_value": interrupt.value,
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "snapshot_objects",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_snapshot_shape_scenario() -> list[dict]:
    """`StateSnapshot` containers are tuples and metadata carries `parents`."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_edge(START, "a")
        graph.add_edge("a", END)
        app = graph.compile(checkpointer=LgInMemorySaver())
        config = {"configurable": {"thread_id": "snapshot-lg"}}
        app.invoke({"value": 0}, config)
        snapshot = app.get_state(config)
        return {
            "next": type(snapshot.next).__name__,
            "interrupts": type(snapshot.interrupts).__name__,
            "tasks": type(snapshot.tasks).__name__,
            "parents": snapshot.metadata.get("parents"),
        }

    def rs_run():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_edge(rs.START, "a")
        graph.add_edge("a", rs.END)
        app = graph.compile(checkpointer=rs.InMemorySaver())
        config = {"configurable": {"thread_id": "snapshot-rs"}}
        app.invoke({"value": 0}, config)
        snapshot = app.get_state(config)
        return {
            "next": type(snapshot.next).__name__,
            "interrupts": type(snapshot.interrupts).__name__,
            "tasks": type(snapshot.tasks).__name__,
            "parents": snapshot.metadata.get("parents"),
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "snapshot_shape",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_react_agent_loop_scenario() -> list[dict]:
    """`create_react_agent` runs the model, the tools, then the model again."""

    def build(engine):
        from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
        from langchain_core.messages import AIMessage

        class _Fake(GenericFakeChatModel):
            def bind_tools(self, tools, **kwargs):
                return self

        model = _Fake(
            messages=iter(
                [
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "double", "args": {"x": 21}, "id": "c1", "type": "tool_call"}
                        ],
                    ),
                    AIMessage(content="the answer is 42"),
                ]
            )
        )

        def double(x: int) -> int:
            """Double a number."""
            return x * 2

        if engine == "lg":
            return LgCreateReactAgent(model, [double])
        return rs.prebuilt.create_react_agent(model, [double])

    prompt = {"messages": [{"role": "user", "content": "double 21"}]}

    def collect(engine):
        app = build(engine)
        output = app.invoke(prompt)
        messages = output["messages"]
        def field(message, name, default=None):
            if isinstance(message, dict):
                return message.get(name, default)
            return getattr(message, name, default)

        # LangGraph's `HumanMessage.type` is "human"; the extension stores dict messages with
        # `role: "user"`, so the two spellings are folded together here.
        role_aliases = {"human": "user", "assistant": "ai", "ai": "ai", "tool": "tool", "user": "user"}
        return [
            {
                "type": role_aliases.get(
                    field(message, "type") or field(message, "role"), field(message, "type")
                ),
                "content": str(field(message, "content") or ""),
                "tool_calls": [call["name"] for call in (field(message, "tool_calls") or [])],
            }
            for message in messages
        ]

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "react_agent_loop",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_message_token_scenario() -> list[dict]:
    """`stream_mode="messages"` streams model tokens with LangGraph's metadata."""

    prompt = {"messages": [{"role": "user", "content": "hi"}]}

    def build(engine):
        from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
        from langchain_core.messages import AIMessage

        model = GenericFakeChatModel(messages=iter([AIMessage(content="hello world")]))
        if engine == "lg":
            graph = LgStateGraph(_MessagesState)
            graph.add_node("model", lambda state: {"messages": [model.invoke(state["messages"])]})
            graph.add_edge(START, "model")
            graph.add_edge("model", END)
            return graph.compile()
        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("model", lambda state: {"messages": [model.invoke(state["messages"])]})
        graph.add_edge(rs.START, "model")
        graph.add_edge("model", rs.END)
        return graph.compile()

    def collect(engine):
        chunks = list(build(engine).stream(prompt, stream_mode="messages"))
        return [
            {
                "content": chunk[0].content,
                "node": chunk[1].get("langgraph_node"),
                "step": chunk[1].get("langgraph_step"),
                "has_checkpoint_ns": str(chunk[1].get("checkpoint_ns", "")).startswith("model:"),
                "path": list(chunk[1].get("langgraph_path") or ()),
                "triggers": list(chunk[1].get("langgraph_triggers") or ()),
            }
            for chunk in chunks
        ]

    lg_value, rs_value = collect("lg"), collect("rs")
    return [
        {
            "scenario": "message_tokens",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: collect("rs")),
                "lg": measure(lambda: collect("lg")),
            },
        }
    ]


def run_subgraph_stream_scenario() -> list[dict]:
    """`subgraphs=True` reports every chunk as `(namespace, payload)`, `()` at the top level."""

    class LgState(TypedDict, total=False):
        value: int

    def normalise(chunks):
        # Namespaces carry task ids, so compare the node part of each namespace.
        return [
            ([ns.split(":")[0] for ns in namespace], payload)
            for namespace, payload in chunks
        ]

    def lg_run(mode):
        child = LgStateGraph(LgState)
        child.add_node("inner", lambda state: {"value": 7})
        child.add_edge(START, "inner")
        child.add_edge("inner", END)
        parent = LgStateGraph(LgState)
        parent.add_node("sub", child.compile())
        parent.add_node("tail", lambda state: {"value": 9})
        parent.add_edge(START, "sub")
        parent.add_edge("sub", "tail")
        parent.add_edge("tail", END)
        return normalise(
            list(parent.compile().stream({"value": 0}, stream_mode=mode, subgraphs=True))
        )

    def rs_run(mode):
        child = rs.StateGraph({"value": "last_value"})
        child.add_node("inner", lambda state: {"value": 7})
        child.add_edge(rs.START, "inner")
        child.add_edge("inner", rs.END)
        parent = rs.StateGraph({"value": "last_value"})
        parent.add_node("sub", child.compile())
        parent.add_node("tail", lambda state: {"value": 9})
        parent.add_edge(rs.START, "sub")
        parent.add_edge("sub", "tail")
        parent.add_edge("tail", rs.END)
        return normalise(
            list(parent.compile().stream({"value": 0}, stream_mode=mode, subgraphs=True))
        )

    cases = {}
    for mode in ("updates", "values"):
        cases[mode] = {"rs": rs_run(mode), "lg": lg_run(mode)}
    return [
        {
            "scenario": "subgraph_stream",
            "rs": {name: item["rs"] for name, item in cases.items()},
            "lg": {name: item["lg"] for name, item in cases.items()},
            "equivalent": all(item["rs"] == item["lg"] for item in cases.values()),
            "bench": {
                "rs": measure(lambda: rs_run("updates")),
                "lg": measure(lambda: lg_run("updates")),
            },
        }
    ]


def run_tasks_stream_scenario() -> list[dict]:
    """`stream_mode="tasks"` payloads carry id/name/input/triggers (no extra keys)."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_run():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        chunks = list(graph.compile().stream({"value": 0}, stream_mode="tasks"))
        return [
            {"keys": sorted(chunk), "name": chunk["name"], "input": chunk.get("input"),
             "triggers": list(chunk.get("triggers") or ())}
            for chunk in chunks
        ]

    def rs_run():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", rs.END)
        chunks = list(graph.compile().stream({"value": 0}, stream_mode="tasks"))
        return [
            {"keys": sorted(chunk), "name": chunk["name"], "input": chunk.get("input"),
             "triggers": list(chunk.get("triggers") or ())}
            for chunk in chunks
        ]

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "tasks_stream",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_wrap_tool_call_scenario() -> list[dict]:
    """`ToolNode(wrap_tool_call=...)` middleware sees the request and can replace the result."""

    def add(a: int, b: int) -> int:
        """Add two numbers."""
        return a + b

    call = {"role": "ai", "content": "", "tool_calls": [
        {"name": "add", "args": {"a": 1, "b": 2}, "id": "c1", "type": "tool_call"}
    ]}

    def lg_run():
        class S(TypedDict):
            messages: Annotated[list, add_messages]

        seen = []

        def wrap(request, handler):
            seen.append((type(request).__name__, request.tool_call["name"]))
            return handler(request)

        graph = LgStateGraph(S)
        graph.add_node("tools", LgToolNode([add], wrap_tool_call=wrap))
        graph.add_edge(START, "tools")
        graph.add_edge("tools", END)
        out = graph.compile().invoke({"messages": [call]})
        last = out["messages"][-1]
        return {"seen": seen, "status": getattr(last, "status", None), "content": str(last.content)}

    def rs_run():
        seen = []

        def wrap(request, handler):
            seen.append((type(request).__name__, request.tool_call["name"]))
            return handler(request)

        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("tools", rs.prebuilt.ToolNode([add], wrap_tool_call=wrap))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        out = graph.compile().invoke({"messages": [call]})
        last = out["messages"][-1]
        return {
            "seen": seen,
            "status": message_field(last, "status"),
            "content": str(message_field(last, "content")),
        }

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "wrap_tool_call",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_validation_node_scenario() -> list[dict]:
    """`ValidationNode` answers every tool call with a validated `ToolMessage`."""

    def search(query: str) -> str:
        """Search for a query."""
        return "results"

    def need_int(count: int) -> str:
        """Needs an int."""
        return "done"

    calls = [
        {"name": "search", "args": {"query": "x"}, "id": "c1", "type": "tool_call"},
        {"name": "need_int", "args": {"count": "nope"}, "id": "c2", "type": "tool_call"},
    ]

    def lg_run():
        class S(TypedDict):
            messages: Annotated[list, add_messages]

        graph = LgStateGraph(S)
        graph.add_node("validate", LgValidationNode([search, need_int]))
        graph.add_edge(START, "validate")
        graph.add_edge("validate", END)
        out = graph.compile().invoke(
            {"messages": [{"role": "ai", "content": "", "tool_calls": calls}]}
        )
        return [
            {"status": getattr(m, "status", None), "name": m.name, "content": str(m.content)[:40]}
            for m in out["messages"]
        ]

    def rs_run():
        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("validate", rs.prebuilt.ValidationNode([search, need_int]))
        graph.set_entry_point("validate")
        graph.set_finish_point("validate")
        out = graph.compile().invoke(
            {"messages": [{"role": "ai", "content": "", "tool_calls": calls}]}
        )
        return [
            {
                "status": message_field(m, "status"),
                "name": message_field(m, "name"),
                "content": str(message_field(m, "content"))[:40],
            }
            for m in out["messages"]
        ]

    lg_value, rs_value = lg_run(), rs_run()
    return [
        {
            "scenario": "validation_node",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {"rs": measure(rs_run), "lg": measure(lg_run)},
        }
    ]


def run_tool_error_scenario() -> list[dict]:
    """`ToolNode(handle_tool_errors=...)`: error ToolMessages and propagation."""

    def boom(query: str) -> str:
        """Always fails."""
        raise ValueError("kaboom")

    call = {"role": "ai", "content": "", "tool_calls": [
        {"name": "boom", "args": {"query": "x"}, "id": "c1", "type": "tool_call"}
    ]}

    def lg_run(handler):
        node = LgToolNode([boom], handle_tool_errors=handler)

        class S(TypedDict):
            messages: Annotated[list, add_messages]

        graph = LgStateGraph(S)
        graph.add_node("tools", node)
        graph.add_edge(START, "tools")
        graph.add_edge("tools", END)
        try:
            out = graph.compile().invoke({"messages": [{"role": "user", "content": "go"}, call]})
            last = out["messages"][-1]
            return {"status": getattr(last, "status", None), "content": str(last.content)}
        except Exception as exc:  # noqa: BLE001
            return {"failed": type(exc).__name__}

    def rs_run(handler):
        graph = rs.StateGraph({"messages": "add_messages"})
        graph.add_node("tools", rs.prebuilt.ToolNode([boom], handle_tool_errors=handler))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        try:
            out = graph.compile().invoke({"messages": [{"role": "user", "content": "go"}, call]})
            last = out["messages"][-1]
            return {
            "status": message_field(last, "status"),
            "content": str(message_field(last, "content")),
        }
        except Exception as exc:  # noqa: BLE001
            return {"failed": type(exc).__name__}

    seen: dict[str, list[str]] = {"rs": [], "lg": []}

    def make_handler(engine):
        def handler(error):
            seen[engine].append(type(error).__name__)
            return f"handled {error}"

        return handler

    cases = {}
    for label, handler in (
        ("default", True),
        ("message", "nope"),
        ("callable", lambda error: f"handled {error}"),
    ):
        cases[label] = {"rs": rs_run(handler), "lg": lg_run(handler)}
    cases["callable_types"] = {
        "rs": rs_run(make_handler("rs")),
        "lg": lg_run(make_handler("lg")),
    }
    # Type (and tuple-of-types) filtering: non-matching exceptions propagate.
    cases["type_match"] = {"rs": rs_run(ValueError), "lg": lg_run(ValueError)}
    cases["type_tuple"] = {"rs": rs_run((ValueError, KeyError)), "lg": lg_run((ValueError, KeyError))}
    cases["type_miss"] = {"rs": rs_run(KeyError), "lg": lg_run(KeyError)}
    cases["seen"] = {"rs": seen["rs"], "lg": seen["lg"]}
    return [
        {
            "scenario": "tool_errors",
            "rs": {name: item["rs"] for name, item in cases.items()},
            "lg": {name: item["lg"] for name, item in cases.items()},
            "equivalent": all(item["rs"] == item["lg"] for item in cases.values()),
            "bench": {
                "rs": measure(lambda: rs_run(True)),
                "lg": measure(lambda: lg_run(True)),
            },
        }
    ]


def run_command_graph_scenario() -> list[dict]:
    """`Command(graph=<name>)` from a parent node routes by `goto` (only PARENT crosses graphs)."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_build(graph_name):
        child = LgStateGraph(LgState)
        child.add_node("inner", lambda state: {"value": 7})
        child.add_edge(START, "inner")
        child.add_edge("inner", END)
        parent = LgStateGraph(LgState)
        parent.add_node(
            "start",
            lambda state: LgCommand(goto="child", **({"graph": graph_name} if graph_name else {})),
        )
        parent.add_node("child", child.compile())
        parent.add_edge(START, "start")
        parent.add_edge("child", END)
        return parent.compile()

    def rs_build(graph_name):
        child = rs.StateGraph({"value": "last_value"})
        child.add_node("inner", lambda state: {"value": 7})
        child.set_entry_point("inner")
        child.set_finish_point("inner")
        parent = rs.StateGraph({"value": "last_value"})
        parent.add_node(
            "start",
            lambda state: rs.Command(goto="child", **({"graph": graph_name} if graph_name else {})),
        )
        parent.add_node("child", child.compile())
        parent.set_entry_point("start")
        parent.set_finish_point("child")
        return parent.compile()

    cases = {}
    for graph_name in ("child", None):
        key = "with_graph_name" if graph_name else "without"
        cases[key] = {
            "rs": dict(rs_build(graph_name).invoke({"value": 0})),
            "lg": dict(lg_build(graph_name).invoke({"value": 0})),
        }
    return [
        {
            "scenario": "command_graph",
            "rs": {name: item["rs"] for name, item in cases.items()},
            "lg": {name: item["lg"] for name, item in cases.items()},
            "equivalent": all(item["rs"] == item["lg"] for item in cases.values()),
            "bench": {
                "rs": measure(lambda: rs_build(None).invoke({"value": 0})),
                "lg": measure(lambda: lg_build(None).invoke({"value": 0})),
            },
        }
    ]


def run_events_v2_scenario() -> list[dict]:
    """`astream_events(version="v2")` yields LangChain's `on_chain_*` sequence."""

    import asyncio

    class LgState(TypedDict, total=False):
        value: int

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_edge(START, "a")
        graph.add_edge("a", END)
        return graph.compile()

    def rs_build():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        return graph.compile()

    async def collect(app):
        stream = app.astream_events({"value": 0}, version="v2")
        if not hasattr(stream, "__aiter__"):
            stream = await stream
        events = []
        async for event in stream:
            events.append(
                (event["event"], event["name"], tuple(sorted((event.get("data") or {}).keys())))
            )
        return events

    lg_view = asyncio.run(collect(lg_build()))
    rs_view = asyncio.run(collect(rs_build()))
    return [
        {
            "scenario": "events_v2",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(lambda: asyncio.run(collect(rs_build()))),
                "lg": measure(lambda: asyncio.run(collect(lg_build()))),
            },
        }
    ]


def run_send_interrupt_scenario() -> list[dict]:
    """`Send` fan-out tasks interrupt independently and resume by interrupt id."""

    import operator

    class LgState(TypedDict, total=False):
        log: Annotated[list, operator.add]

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("work", lambda state: {"log": [f"{state['value']}:{lg_interrupt({'ask': state['value']})}"]})
        graph.add_conditional_edges(
            START, lambda state: [LgSend("work", {"value": i}) for i in range(2)], ["work"]
        )
        graph.add_edge("work", END)
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_build():
        graph = rs.StateGraph({"log": "append"})
        graph.add_node(
            "work",
            lambda state: {"log": [f"{state['value']}:{rs.interrupt({'ask': state['value']})}"]},
        )
        graph.add_conditional_edges(
            START, lambda state: [rs.Send("work", {"value": i}) for i in range(2)], ["work"]
        )
        graph.set_finish_point("work")
        return graph.compile(checkpointer=rs.InMemorySaver())

    def trace(app, label):
        config = {"configurable": {"thread_id": f"send-int-{label}"}}
        out = app.invoke({"log": []}, config)
        pending = list(out.get("__interrupt__", ()))
        # Parallel `Send` tasks have no defined order, so resume by the interrupt's own value
        # (`ask`) instead of by list position, and compare the resulting log sorted.
        by_ask = {interrupt.value["ask"]: interrupt.id for interrupt in pending}
        steps = [[sorted(by_ask)]]
        for ask, value in ((0, "a"), (1, "b")):
            resume = {by_ask[ask]: value}
            out = app.invoke(
                LgCommand(resume=resume) if label == "lg" else rs.Command(resume=resume), config
            )
            steps.append([
                sorted(out.get("log") or []),
                sorted(i.value["ask"] for i in out.get("__interrupt__", ())),
            ])
        return steps

    rs_view = trace(rs_build(), "rs")
    lg_view = trace(lg_build(), "lg")
    return [
        {
            "scenario": "send_interrupts",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(
                    lambda: rs_build().invoke(
                        {"log": []}, {"configurable": {"thread_id": "send-int-bench-rs"}}
                    )
                ),
                "lg": measure(
                    lambda: lg_build().invoke(
                        {"log": []}, {"configurable": {"thread_id": "send-int-bench"}}
                    )
                ),
            },
        }
    ]


def run_subgraph_interrupt_scenario() -> list[dict]:
    """An interrupt inside a subgraph surfaces on the parent and resumes from the parent."""

    class LgState(TypedDict, total=False):
        log: list

    def lg_build():
        child = LgStateGraph(LgState)
        child.add_node("inner", lambda state: {"log": [lg_interrupt({"from": "child"})]})
        child.add_edge(START, "inner")
        child.add_edge("inner", END)
        parent = LgStateGraph(LgState)
        parent.add_node("child", child.compile())
        parent.add_edge(START, "child")
        parent.add_edge("child", END)
        return parent.compile(checkpointer=LgInMemorySaver())

    def rs_build():
        child = rs.StateGraph({"log": "append"})
        child.add_node("inner", lambda state: {"log": [rs.interrupt({"from": "child"})]})
        child.set_entry_point("inner")
        child.set_finish_point("inner")
        parent = rs.StateGraph({"log": "append"})
        parent.add_node("child", child.compile())
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        return parent.compile(checkpointer=rs.InMemorySaver())

    def trace(app, label, resume_command):
        config = {"configurable": {"thread_id": f"subgraph-int-{label}"}}
        out = app.invoke({"log": []}, config)
        paused = [interrupt.value for interrupt in out.get("__interrupt__", ())]
        out = app.invoke(resume_command(resume="yes"), config)
        state = app.get_state(config)
        return {
            "paused": paused,
            "resumed": out.get("log"),
            "remaining": [interrupt.value for interrupt in out.get("__interrupt__", ())],
            "next": list(state.next),
        }

    rs_view = trace(rs_build(), "rs", rs.Command)
    lg_view = trace(lg_build(), "lg", LgCommand)
    return [
        {
            "scenario": "subgraph_interrupt",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(
                    lambda: rs_build().invoke(
                        {"log": []}, {"configurable": {"thread_id": "subgraph-int-bench-rs"}}
                    )
                ),
                "lg": measure(
                    lambda: lg_build().invoke(
                        {"log": []}, {"configurable": {"thread_id": "subgraph-int-bench"}}
                    )
                ),
            },
        }
    ]


def run_multi_resume_scenario() -> list[dict]:
    """Repeated resumes keep consuming one value per interrupt, as LangGraph does."""

    import operator

    class LgState(TypedDict, total=False):
        log: Annotated[list, operator.add]

    def lg_loop():
        graph = LgStateGraph(LgState)

        def step(state):
            answer = lg_interrupt({"ask": len(state.get("log") or [])})
            return {"log": [answer]}

        graph.add_node("step", step)
        graph.add_edge(START, "step")
        graph.add_conditional_edges(
            "step", lambda state: "step" if len(state.get("log") or []) < 3 else END
        )
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_loop():
        graph = rs.StateGraph({"log": "append"})

        def step(state):
            answer = rs.interrupt({"ask": len(state.get("log") or [])})
            return {"log": [answer]}

        graph.add_node("step", step)
        graph.set_entry_point("step")
        graph.add_conditional_edges(
            "step", lambda state: "step" if len(state.get("log") or []) < 3 else END
        )
        return graph.compile(checkpointer=rs.InMemorySaver())

    def lg_twice():
        class LgSingle(TypedDict, total=False):
            log: list

        graph = LgStateGraph(LgSingle)

        def two(state):
            first = lg_interrupt({"ask": 1})
            second = lg_interrupt({"ask": 2})
            return {"log": [first, second]}

        graph.add_node("two", two)
        graph.add_edge(START, "two")
        graph.add_edge("two", END)
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_twice():
        graph = rs.StateGraph({"log": "last_value"})

        def two(state):
            first = rs.interrupt({"ask": 1})
            second = rs.interrupt({"ask": 2})
            return {"log": [first, second]}

        graph.add_node("two", two)
        graph.set_entry_point("two")
        graph.set_finish_point("two")
        return graph.compile(checkpointer=rs.InMemorySaver())

    def resume_with(resume_command, value):
        # `rs.Command` takes the resume value as a keyword; `LgCommand` accepts it positionally.
        return resume_command(resume=value)

    def loop_trace(app, label, resume_command):
        config = {"configurable": {"thread_id": f"resume-{label}"}}
        app.invoke({"log": []}, config)
        trace = []
        for value in ("one", "two", "three"):
            out = app.invoke(resume_with(resume_command, value), config)
            trace.append(
                (
                    out.get("log"),
                    [interrupt.value for interrupt in out.get("__interrupt__", ())],
                )
            )
        return trace

    def twice_trace(app, label, resume_command):
        config = {"configurable": {"thread_id": f"twice-{label}"}}
        out = app.invoke({"log": []}, config)
        trace = [[interrupt.value for interrupt in out.get("__interrupt__", ())]]
        for value in ("A", "B"):
            out = app.invoke(resume_with(resume_command, value), config)
            trace.append(
                [
                    out.get("log"),
                    [interrupt.value for interrupt in out.get("__interrupt__", ())],
                ]
            )
        return trace

    lg_view = {
        "loop": loop_trace(lg_loop(), "lg", LgCommand),
        "twice": twice_trace(lg_twice(), "lg", LgCommand),
    }
    rs_view = {
        "loop": loop_trace(rs_loop(), "rs", rs.Command),
        "twice": twice_trace(rs_twice(), "rs", rs.Command),
    }
    return [
        {
            "scenario": "multi_resume",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(
                    lambda: rs_loop().invoke(
                        {"log": []}, {"configurable": {"thread_id": "resume-bench"}}
                    )
                ),
                "lg": measure(
                    lambda: lg_loop().invoke(
                        {"log": []}, {"configurable": {"thread_id": "resume-bench"}}
                    )
                ),
            },
        }
    ]


def run_task_id_shape_scenario() -> list[dict]:
    """Task ids and subgraph namespaces are UUID-shaped, as in LangGraph."""

    import re

    class LgState(TypedDict, total=False):
        value: int

    uuid_re = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

    def lg_ids():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_edge(START, "a")
        graph.add_edge("a", END)
        return [part["id"] for part in graph.compile().stream({"value": 0}, stream_mode="tasks")]

    def rs_ids():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        return [
            part["data"]["id"]
            for part in graph.compile().stream({"value": 0}, stream_mode="tasks", version="v2")
        ]

    def lg_namespaces():
        child = LgStateGraph(LgState)
        child.add_node("inner", lambda state: {"value": 1})
        child.add_edge(START, "inner")
        child.add_edge("inner", END)
        parent = LgStateGraph(LgState)
        parent.add_node("child", child.compile())
        parent.add_edge(START, "child")
        parent.add_edge("child", END)
        parts = list(parent.compile().stream({"value": 0}, stream_mode="updates", subgraphs=True))
        return sorted({ns[0] for ns, _ in parts if ns})

    def rs_namespaces():
        child = rs.StateGraph({"value": "last_value"})
        child.add_node("inner", lambda state: {"value": 1})
        child.set_entry_point("inner")
        child.set_finish_point("inner")
        parent = rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child.compile())
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        parts = list(parent.compile().stream({"value": 0}, stream_mode="updates", subgraphs=True))
        return sorted({part[0][0] for part in parts if isinstance(part, tuple) and part[0]})

    def shape(ids, namespaces):
        return {
            "ids_uuid": all(uuid_re.match(value) for value in ids),
            "namespaces_uuid": all(
                uuid_re.match(value.split(":", 1)[-1]) for value in namespaces
            ),
        }

    lg_view = shape(lg_ids(), lg_namespaces())
    rs_view = shape(rs_ids(), rs_namespaces())
    return [
        {
            "scenario": "task_id_shape",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(lambda: rs_ids()),
                "lg": measure(lambda: lg_ids()),
            },
        }
    ]


def run_graph_export_scenario() -> list[dict]:
    """`get_graph()` exposes LangGraph's node/edge structure (including conditional edges)."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(START, "a")
        graph.add_conditional_edges("a", lambda state: "b", {"b": "b"})
        graph.add_edge("b", END)
        return graph.compile()

    def rs_build():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.set_entry_point("a")
        graph.add_conditional_edges("a", lambda state: "b", {"b": "b"})
        graph.set_finish_point("b")
        return graph.compile()

    def describe(app):
        from langchain_core.runnables.graph import Graph as LangChainGraph

        graph = app.get_graph()
        return {
            # The class name, not the module path: `langgraph_rs` subclasses LangChain's `Graph`,
            # so the module differs by design and only the relationship is meaningful.
            "type": type(graph).__name__,
            "is_langchain_graph": isinstance(graph, LangChainGraph),
            "nodes": sorted(graph.nodes),
            "edges": sorted(
                (edge.source, edge.target, bool(edge.conditional)) for edge in graph.edges
            ),
        }

    lg_view = describe(lg_build())
    rs_view = describe(rs_build())
    return [
        {
            "scenario": "graph_export_conditional",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(lambda: rs_build().get_graph()),
                "lg": measure(lambda: lg_build().get_graph()),
            },
        }
    ]


def run_error_handler_scenario() -> list[dict]:
    """A callable `error_handler` runs `__error_handler__<node>` and ends that branch."""

    class LgState(TypedDict, total=False):
        value: int
        note: str

    def failing(state):
        raise ValueError("nope")

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("boom", failing, error_handler=lambda state: {"note": f"handled:{state}"})
        graph.add_node("after", lambda state: {"value": 99})
        graph.add_edge(START, "boom")
        graph.add_edge("boom", "after")
        graph.add_edge("after", END)
        return graph.compile()

    def rs_build():
        graph = rs.StateGraph({"value": "last_value", "note": "last_value"})
        graph.add_node(
            "boom", failing, error_handler=lambda state: {"note": f"handled:{state}"}
        )
        graph.add_node("after", lambda state: {"value": 99})
        graph.set_entry_point("boom")
        graph.add_edge("boom", "after")
        graph.set_finish_point("after")
        return graph.compile()

    lg_result = lg_build().invoke({"value": 0})
    rs_result = rs_build().invoke({"value": 0})
    lg_names = sorted(lg_build().get_graph().nodes)
    rs_names = sorted(node["id"] for node in rs_build().get_graph().to_dict()["nodes"])
    return [
        {
            "scenario": "error_handler",
            "rs": {"result": rs_result, "nodes": rs_names},
            "lg": {"result": lg_result, "nodes": lg_names},
            "equivalent": rs_result == lg_result and rs_names == lg_names,
            "bench": {
                "rs": measure(lambda: rs_build().invoke({"value": 0})),
                "lg": measure(lambda: lg_build().invoke({"value": 0})),
            },
        }
    ]


def run_debug_stream_scenario() -> list[dict]:
    """`stream_mode="debug"` mirrors LangGraph: same entry kinds, steps and payload keys."""

    class LgState(TypedDict, total=False):
        value: int

    def lg_build(checkpointer):
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        saver = LgInMemorySaver() if checkpointer else None
        return graph.compile(checkpointer=saver)

    def rs_build(checkpointer):
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.set_entry_point("a")
        graph.add_edge("a", "b")
        graph.set_finish_point("b")
        saver = rs.InMemorySaver() if checkpointer else None
        return graph.compile(checkpointer=saver)

    def describe(app, label, checkpointer):
        call = {"configurable": {"thread_id": f"debug-{label}"}} if checkpointer else {}
        out = []
        for part in app.stream({"value": 0}, call, stream_mode="debug"):
            payload = part.get("payload") or {}
            out.append((part["type"], part["step"], tuple(sorted(payload.keys()))))
        return out

    comparisons = {}
    for checkpointer in (False, True):
        key = "with_checkpointer" if checkpointer else "plain"
        comparisons[key] = {
            "rs": describe(rs_build(checkpointer), "rs", checkpointer),
            "lg": describe(lg_build(checkpointer), "lg", checkpointer),
        }
    return [
        {
            "scenario": "debug_stream",
            "rs": {name: item["rs"] for name, item in comparisons.items()},
            "lg": {name: item["lg"] for name, item in comparisons.items()},
            "equivalent": all(item["rs"] == item["lg"] for item in comparisons.values()),
            "bench": {
                "rs": measure(lambda: list(rs_build(False).stream({"value": 0}, stream_mode="debug"))),
                "lg": measure(lambda: list(lg_build(False).stream({"value": 0}, stream_mode="debug"))),
            },
        }
    ]


def run_durability_pause_scenario() -> list[dict]:
    """`durability="exit"` keeps one checkpoint at a pause and one after the resume."""

    class LgState(TypedDict, total=False):
        value: int
        log: list

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("gate", lambda state: {"log": [lg_interrupt("ok?")]})
        graph.add_edge(START, "a")
        graph.add_edge("a", "gate")
        graph.add_edge("gate", END)
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_build():
        graph = rs.StateGraph({"value": "last_value", "log": "append"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("gate", lambda state: {"log": [rs.interrupt("ok?")]})
        graph.set_entry_point("a")
        graph.add_edge("a", "gate")
        graph.set_finish_point("gate")
        return graph.compile(checkpointer=rs.InMemorySaver())

    def history(app, config):
        return [(snap.metadata.get("source"), snap.metadata.get("step"), list(snap.next))
                for snap in app.get_state_history(config)]

    results = {}
    for label, build in (("rs", rs_build), ("lg", lg_build)):
        app = build()
        config = {"configurable": {"thread_id": f"durability-{label}"}}
        payload = {"value": 0, "log": []}
        app.invoke(payload, config, durability="exit")
        paused = history(app, config)
        app.invoke(LgCommand(resume="yes") if label == "lg" else rs.Command(resume="yes"),
                   config, durability="exit")
        results[label] = {
            "paused": paused,
            "resumed": history(app, config),
            "final": dict(app.get_state(config).values),
        }
    return [
        {
            "scenario": "durability_pause",
            "rs": results["rs"],
            "lg": results["lg"],
            "equivalent": results["rs"] == results["lg"],
            "bench": {
                "rs": measure(
                    lambda: rs_build().invoke(
                        {"value": 0, "log": []},
                        {"configurable": {"thread_id": "durability-bench-rs"}},
                    )
                ),
                "lg": measure(
                    lambda: lg_build().invoke(
                        {"value": 0, "log": []},
                        {"configurable": {"thread_id": "durability-bench-lg"}},
                    )
                ),
            },
        }
    ]


def run_message_stream_scenario() -> list[dict]:
    """`stream_mode="messages"` yields a message chunk plus node/step/trigger metadata."""
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage as LcAIMessage

    class LgState(TypedDict, total=False):
        messages: list

    def lg_build():
        model = GenericFakeChatModel(messages=iter([LcAIMessage("second")]))
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"messages": []})
        graph.add_node("b", lambda state: {"messages": [model.invoke(state["messages"])]})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        return graph.compile()

    def rs_build():
        model = GenericFakeChatModel(messages=iter([LcAIMessage("second")]))
        graph = rs.StateGraph({"messages": "append"})
        graph.add_node("a", lambda state: {"messages": []})
        graph.add_node("b", lambda state: {"messages": [model.invoke(state["messages"])]})
        graph.set_entry_point("a")
        graph.add_edge("a", "b")
        graph.set_finish_point("b")
        return graph.compile()

    keys = ("langgraph_node", "langgraph_step", "langgraph_triggers", "langgraph_path")

    def describe(chunk, metadata):
        content = getattr(chunk, "content", chunk)
        return {
            "type": type(chunk).__name__,
            "content": content,
            "meta": {key: tuple(metadata[key]) if isinstance(metadata.get(key), (list, tuple))
                     else metadata.get(key) for key in keys},
        }

    lg_chunk, lg_meta = next(iter(lg_build().stream({"messages": []}, stream_mode="messages")))
    rs_chunk, rs_meta = next(iter(rs_build().stream({"messages": []}, stream_mode="messages")))
    lg_view = describe(lg_chunk, lg_meta)
    rs_view = describe(rs_chunk, rs_meta)
    return [
        {
            "scenario": "message_stream",
            "rs": rs_view,
            "lg": lg_view,
            "equivalent": rs_view == lg_view,
            "bench": {
                "rs": measure(
                    lambda: list(rs_build().stream({"messages": []}, stream_mode="messages"))
                ),
                "lg": measure(
                    lambda: list(lg_build().stream({"messages": []}, stream_mode="messages"))
                ),
            },
        }
    ]


def run_bulk_update_scenario() -> list[dict]:
    """`bulk_update_state` writes one checkpoint per superstep and unions each superstep's next."""

    class LgState(TypedDict, total=False):
        value: int
        note: str

    def lg_build():
        graph = LgStateGraph(LgState)
        graph.add_node("a", lambda state: {"value": (state.get("value") or 0) + 1})
        graph.add_node("b", lambda state: {"value": (state.get("value") or 0) + 10})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_build():
        graph = rs.StateGraph({"value": "last", "note": "last"})
        graph.add_node("a", lambda state: {"value": (state.get("value") or 0) + 1})
        graph.add_node("b", lambda state: {"value": (state.get("value") or 0) + 10})
        graph.set_entry_point("a")
        graph.add_edge("a", "b")
        graph.set_finish_point("b")
        return graph.compile(checkpointer=rs.InMemorySaver())

    supersteps = [
        [({"value": 100}, "a", None)],
        [({"note": "n1"}, "a", None), ({"value": 200}, "b", None)],
    ]
    lg, rs_graph = lg_build(), rs_build()
    lg_cfg = {"configurable": {"thread_id": "bulk-lg"}}
    rs_cfg = {"configurable": {"thread_id": "bulk-rs"}}
    lg.invoke({"value": 0}, lg_cfg)
    rs_graph.invoke({"value": 0}, rs_cfg)
    before_lg = len(list(lg.get_state_history(lg_cfg)))
    before_rs = len(list(rs_graph.get_state_history(rs_cfg)))
    lg_bulk = lg.bulk_update_state(lg_cfg, supersteps)
    rs_bulk = rs_graph.bulk_update_state(rs_cfg, supersteps)
    lg_after = len(list(lg.get_state_history(lg_cfg))) - before_lg
    rs_after = len(list(rs_graph.get_state_history(rs_cfg))) - before_rs
    lg_state = dict(lg.get_state(lg_cfg).values)
    rs_state = dict(rs_graph.get_state(rs_cfg).values)
    lg_next = tuple(lg.get_state(lg_cfg).next)
    rs_next = tuple(rs_graph.get_state(rs_cfg).next)
    return [
        {
            "scenario": "bulk_update_state",
            "rs": {
                "added": rs_after,
                "values": rs_state,
                "next": rs_next,
                "config_keys": sorted(rs_bulk),
            },
            "lg": {
                "added": lg_after,
                "values": lg_state,
                "next": lg_next,
                "config_keys": sorted(lg_bulk),
            },
            "equivalent": (
                rs_after,
                rs_state,
                rs_next,
                sorted(rs_bulk),
            )
            == (lg_after, lg_state, lg_next, sorted(lg_bulk)),
            "bench": {
                "rs": measure(
                    lambda: rs_build().invoke(
                        {"value": 0}, {"configurable": {"thread_id": "bulk-bench-rs"}}
                    )
                ),
                "lg": measure(
                    lambda: lg_build().invoke(
                        {"value": 0}, {"configurable": {"thread_id": "bulk-bench-lg"}}
                    )
                ),
            },
        }
    ]


def run_update_state_as_node_scenario() -> list[dict]:
    """`update_state(as_node=...)` decides which node's edges run next, so both sides must agree."""

    def lg_build():
        graph = LgStateGraph(dict)
        graph.add_node("a", lambda state: {"value": state["value"] + 1})
        graph.add_node("b", lambda state: {"value": state["value"] * 10})
        graph.add_edge(START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", END)
        return graph.compile(checkpointer=LgInMemorySaver())

    def rs_build():
        graph = rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": state["value"] + 1})
        graph.add_node("b", lambda state: {"value": state["value"] * 10})
        graph.set_entry_point("a")
        graph.add_edge("a", "b")
        graph.set_finish_point("b")
        return graph.compile(checkpointer=rs.InMemorySaver())

    lg, rs_graph = lg_build(), rs_build()
    lg_results, rs_results = {}, {}
    for as_node in (None, "a", "b"):
        suffix = "default" if as_node is None else as_node
        lg_cfg = {"configurable": {"thread_id": f"as-node-lg-{suffix}"}}
        rs_cfg = {"configurable": {"thread_id": f"as-node-rs-{suffix}"}}
        lg.invoke({"value": 0}, lg_cfg)
        rs_graph.invoke({"value": 0}, rs_cfg)
        kwargs = {} if as_node is None else {"as_node": as_node}
        lg.update_state(lg_cfg, {"value": 99}, **kwargs)
        rs_graph.update_state(rs_cfg, {"value": 99}, **kwargs)
        lg_results[suffix] = {
            "values": dict(lg.get_state(lg_cfg).values),
            "next": tuple(lg.get_state(lg_cfg).next),
        }
        rs_results[suffix] = {
            "values": dict(rs_graph.get_state(rs_cfg).values),
            "next": tuple(rs_graph.get_state(rs_cfg).next),
        }
    return [
        {
            "scenario": "update_state_as_node",
            "rs": rs_results,
            "lg": lg_results,
            "equivalent": rs_results == lg_results,
            "bench": {
                "rs": measure(
                    lambda: rs_build().invoke(
                        {"value": 0}, {"configurable": {"thread_id": "as-node-bench-rs"}}
                    )
                ),
                "lg": measure(
                    lambda: lg_build().invoke(
                        {"value": 0}, {"configurable": {"thread_id": "as-node-bench-lg"}}
                    )
                ),
            },
        }
    ]


def run_task_triggers_scenario() -> list[dict]:
    lg_linear, rs_linear, lg_fan, rs_fan = task_triggers_pair()

    def starts(app, payload):
        out = []
        for part in app.stream(payload, stream_mode="tasks", version="v2"):
            data = part["data"] if isinstance(part, dict) else part
            if data.get("result") is None:
                out.append((data["name"], tuple(data.get("triggers") or ())))
        return sorted(out)

    lg_linear_tasks = starts(lg_linear, {"value": 0})
    rs_linear_tasks = starts(rs_linear, {"value": 0, "log": []})
    lg_fan_tasks = starts(lg_fan, {"value": 0, "log": []})
    rs_fan_tasks = starts(rs_fan, {"value": 0, "log": []})
    return [
        {
            "scenario": "task_triggers",
            "rs": {"linear": rs_linear_tasks, "fan": rs_fan_tasks},
            "lg": {"linear": lg_linear_tasks, "fan": lg_fan_tasks},
            "equivalent": rs_linear_tasks == lg_linear_tasks and rs_fan_tasks == lg_fan_tasks,
            "bench": {
                "rs": measure(lambda: rs_linear.invoke({"value": 0, "log": []})),
                "lg": measure(lambda: lg_linear.invoke({"value": 0, "log": []})),
            },
        }
    ]


def run_subgraph_updates_scenario() -> list[dict]:
    lg, rs_graph = subgraph_updates_pair()
    lg_flat = [
        part["data"]
        for part in lg.stream({"value": 0}, stream_mode="updates", version="v2")
    ]
    rs_flat = [
        part["data"]
        for part in rs_graph.stream({"value": 0}, stream_mode="updates", version="v2")
    ]
    lg_ns = [
        (part["ns"], part["data"])
        for part in lg.stream({"value": 0}, stream_mode="updates", subgraphs=True, version="v2")
    ]
    rs_ns = [
        (part["ns"], part["data"])
        for part in rs_graph.stream(
            {"value": 0}, stream_mode="updates", subgraphs=True, version="v2"
        )
    ]
    # Namespace ids are opaque (LangGraph uses uuids), so compare the names only.
    def names(parts):
        return [
            (tuple(item.split(":")[0] for item in ns), data) for ns, data in parts
        ]

    return [
        {
            "scenario": "subgraph_updates",
            "rs": {"flat": rs_flat, "ns": names(rs_ns)},
            "lg": {"flat": lg_flat, "ns": names(lg_ns)},
            "equivalent": rs_flat == lg_flat and names(rs_ns) == names(lg_ns),
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 0})),
                "lg": measure(lambda: lg.invoke({"value": 0})),
            },
        }
    ]


def run_parallel_interrupt_scenario() -> list[dict]:
    lg, rs_graph = parallel_interrupt_pair()
    lg_cfg = {"configurable": {"thread_id": "par-lg"}}
    rs_cfg = {"configurable": {"thread_id": "par-rs"}}
    lg_out = lg.invoke({}, lg_cfg)
    rs_out = rs_graph.invoke({}, rs_cfg)
    lg_payloads = sorted(interrupt.value["ask"] for interrupt in lg_out["__interrupt__"])
    rs_payloads = sorted(interrupt.value["ask"] for interrupt in rs_out["__interrupt__"])
    lg_resume = lg.invoke(
        LgCommand(resume={item.id: f"v{item.value['ask']}" for item in lg_out["__interrupt__"]}),
        lg_cfg,
    )
    rs_resume = rs_graph.invoke(
        rs.Command(resume={item.id: f"v{item.value['ask']}" for item in rs_out["__interrupt__"]}),
        rs_cfg,
    )
    lg_state = {"a": lg_resume.get("a"), "b": lg_resume.get("b")}
    rs_state = {"a": rs_resume.get("a"), "b": rs_resume.get("b")}
    return [
        {
            "scenario": "parallel_interrupts",
            "rs": {"payloads": rs_payloads, "resumed": rs_state},
            "lg": {"payloads": lg_payloads, "resumed": lg_state},
            "equivalent": rs_payloads == lg_payloads and rs_state == lg_state,
            "bench": {
                "rs": measure(
                    lambda: rs_graph.invoke({}, {"configurable": {"thread_id": "par-bench-rs"}})
                ),
                "lg": measure(
                    lambda: lg.invoke({}, {"configurable": {"thread_id": "par-bench-lg"}})
                ),
            },
        }
    ]


def run_linear_scenarios() -> list[dict]:
    results = []

    lg_graph, rs_graph = lg_linear(), rs_linear()
    lg_value = lg_graph.invoke({"value": 0})
    rs_value = rs_graph.invoke({"value": 0})
    results.append(
        {
            "scenario": "linear_10",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 0})),
                "lg": measure(lambda: lg_graph.invoke({"value": 0})),
            },
        }
    )

    lg_graph, rs_graph = lg_conditional(), rs_conditional()
    lg_value = lg_graph.invoke({})
    rs_value = rs_graph.invoke({})
    results.append(
        {
            "scenario": "conditional_branch",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({})),
                "lg": measure(lambda: lg_graph.invoke({})),
            },
        }
    )

    lg_graph, rs_graph = lg_loop(), rs_loop()
    lg_value = lg_graph.invoke({"value": 0})
    rs_value = rs_graph.invoke({"value": 0})
    results.append(
        {
            "scenario": "loop_until_5",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 0})),
                "lg": measure(lambda: lg_graph.invoke({"value": 0})),
            },
        }
    )

    lg_graph, rs_graph = lg_linear(), rs_linear()
    lg_values = lg_graph.batch([{"value": 0}, {"value": 10}])
    rs_values = rs_graph.batch([{"value": 0}, {"value": 10}])
    results.append(
        {
            "scenario": "batch_2_inputs",
            "rs": rs_values,
            "lg": lg_values,
            "equivalent": rs_values == lg_values,
            "bench": {
                "rs": measure(
                    lambda: rs_graph.batch([{"value": 0}, {"value": 10}])
                ),
                "lg": measure(
                    lambda: lg_graph.batch([{"value": 0}, {"value": 10}])
                ),
            },
        }
    )
    # Managed values
    lg_managed = lg_managed_graph()
    rs_managed = rs_managed_graph()
    lg_value = lg_managed.invoke({}, {"recursion_limit": 5})
    rs_value = rs_managed.invoke({})
    results.append(
        {
            "scenario": "managed_values",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_managed.invoke({})),
                "lg": measure(lambda: lg_managed.invoke({}, {"recursion_limit": 5})),
            },
        }
    )

    # Streaming values (final streamed state)
    lg_graph, rs_graph = lg_linear(), rs_linear()
    lg_chunks = list(lg_graph.stream({"value": 0}, stream_mode="values"))
    rs_chunks = rs_graph.stream({"value": 0}, stream_mode="values")
    lg_value = lg_chunks[-1]
    # A single requested mode yields raw payloads; multi-mode yields (mode, payload) parts.
    def _unpack(chunk):
        if isinstance(chunk, tuple):
            return chunk[-1]
        if isinstance(chunk, dict) and "type" in chunk:
            return chunk["data"]
        return chunk

    rs_value = [_unpack(chunk) for chunk in rs_chunks][-1]
    results.append(
        {
            "scenario": "stream_values",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(
                    lambda: rs_graph.stream({"value": 0}, stream_mode="values")
                ),
                "lg": measure(
                    lambda: list(lg_graph.stream({"value": 0}, stream_mode="values"))
                ),
            },
        }
    )

    # Command(update=...) starts at entry points
    lg_graph, rs_graph = lg_command_graph(), rs_command_graph()
    lg_value = lg_graph.invoke(LgCommand(update={"value": 10}))
    rs_value = rs_graph.invoke(rs.Command(update={"value": 10}))
    results.append(
        {
            "scenario": "command_update",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(
                    lambda: rs_graph.invoke(rs.Command(update={"value": 10}))
                ),
                "lg": measure(
                    lambda: lg_graph.invoke(LgCommand(update={"value": 10}))
                ),
            },
        }
    )

    # Command(goto=...) starts at the target and applies its update.
    lg_graph, rs_graph = lg_command_goto_graph(), rs_command_goto_graph()
    lg_value = lg_graph.invoke(
        LgCommand(goto="target")
    )
    rs_value = rs_graph.invoke(
        rs.Command(goto="target")
    )
    results.append(
        {
            "scenario": "command_goto",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(
                    lambda: rs_graph.invoke(
                        rs.Command(goto="target")
                    )
                ),
                "lg": measure(
                    lambda: lg_graph.invoke(
                        LgCommand(goto="target")
                    )
                ),
            },
        }
    )

    # Retry policy
    lg_graph, lg_calls, lg_counter = lg_retry_graph()
    rs_graph, rs_calls, rs_counter = rs_retry_graph()
    lg_value = lg_graph.invoke({"value": 0})
    rs_value = rs_graph.invoke({"value": 0})
    results.append(
        {
            "scenario": "retry_policy",
            "rs": {"value": rs_value, "calls": rs_calls()},
            "lg": {"value": lg_value, "calls": lg_calls()},
            "equivalent": rs_value == lg_value and rs_calls() == lg_calls(),
            "bench": {
                # The node counter is shared across calls, so reset it before each measured
                # run; otherwise only the first call retries and the bench measures a
                # straight-line invoke.
                "rs": measure(lambda: (rs_counter.__setitem__("count", 0), rs_graph.invoke({"value": 0}))[1]),
                "lg": measure(lambda: (lg_counter.__setitem__("count", 0), lg_graph.invoke({"value": 0}))[1]),
            },
        }
    )

    # Error handler routes a failed node to a fallback.
    lg_graph = lg_error_handler_graph()
    rs_graph = rs_error_handler_graph()
    lg_value = lg_graph.invoke({"value": 0})
    rs_value = rs_graph.invoke({"value": 0})
    results.append(
        {
            "scenario": "error_handler",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 0})),
                "lg": measure(lambda: lg_graph.invoke({"value": 0})),
            },
        }
    )

    # Unhandled node errors surface as failures on both engines.
    lg_failed, lg_message = raise_check(lg_failing_graph(), is_lg=True)
    rs_failed, rs_message = raise_check(rs_failing_graph(), is_lg=False)
    results.append(
        {
            "scenario": "error_propagation",
            "rs": {"failed": rs_failed, "contains_boom": "boom" in rs_message},
            "lg": {"failed": lg_failed, "contains_boom": "boom" in lg_message},
            "equivalent": (
                lg_failed
                == rs_failed
                and ("boom" in lg_message) == ("boom" in rs_message)
            ),
            "bench": {
                "rs": measure(lambda: raise_check(rs_failing_graph(), False)),
                "lg": measure(lambda: raise_check(lg_failing_graph(), True)),
            },
        }
    )

    # Node timeout: LangGraph async cancellation vs the binding's sync worker timeout.
    lg_failed, lg_message = run_lg_timeout()
    rs_failed, rs_message = run_rs_timeout()
    results.append(
        {
            "scenario": "node_timeout",
            "rs": {"failed": rs_failed, "contains_timeout": timeout_marker(rs_message)},
            "lg": {"failed": lg_failed, "contains_timeout": timeout_marker(lg_message)},
            "equivalent": (
                lg_failed == rs_failed
                and timeout_marker(lg_message) == timeout_marker(rs_message)
            ),
            "note": "both engines cancel the async node with a timeout error",
            "bench": {
                "rs": measure_async(run_rs_timeout_async),
                "lg": measure_async(run_lg_timeout_async),
            },
        }
    )

    # Node cache: second identical invocation reuses the cached output.
    lg_graph, lg_cache_calls = lg_cache_graph()
    rs_graph, rs_cache_calls = rs_cache_graph()
    lg_first = lg_graph.invoke({"value": 0})
    lg_second = lg_graph.invoke({"value": 0})
    rs_first = rs_graph.invoke({"value": 0})
    rs_second = rs_graph.invoke({"value": 0})
    results.append(
        {
            "scenario": "node_cache",
            "rs": {"value": rs_second, "calls": rs_cache_calls()},
            "lg": {"value": lg_second, "calls": lg_cache_calls()},
            "equivalent": (
                rs_first == lg_first
                and rs_second == lg_second
                and rs_cache_calls() == lg_cache_calls()
            ),
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 0})),
                "lg": measure(lambda: lg_graph.invoke({"value": 0})),
            },
        }
    )

    # SQLite-backed node cache survives across compiled graphs sharing the file.
    lg_value, rs_value = sqlite_cache_values()
    results.append(
        {
            "scenario": "cache_sqlite",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_sqlite_cache_invoke),
                "lg": measure(lg_sqlite_cache_invoke),
            },
        }
    )

    # v2 stream: compare the final values part (the binding also emits its usage
    # extension chunk, which LangGraph has no equivalent for).
    lg_graph, rs_graph = lg_linear(), rs_linear()
    lg_parts = list(
        lg_graph.stream({"value": 0}, stream_mode=["values"], version="v2")
    )
    rs_parts = rs_graph.stream(
        {"value": 0}, stream_mode=["values"], version="v2"
    )
    lg_value = [part for part in lg_parts if part["type"] == "values"][-1]["data"]
    rs_value = [part for part in rs_parts if part["type"] == "values"][-1]["data"]
    results.append(
        {
            "scenario": "stream_v2_values",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "note": "binding also emits a usage extension chunk",
            "bench": {
                "rs": measure(
                    lambda: rs_graph.stream(
                        {"value": 0}, stream_mode=["values"], version="v2"
                    )
                ),
                "lg": measure(
                    lambda: list(
                        lg_graph.stream(
                            {"value": 0}, stream_mode=["values"], version="v2"
                        )
                    )
                ),
            },
        }
    )

    # LangChain message/token stream. Both engines inject the callback context around node
    # calls, so a plain `model.invoke(...)` reaches the `messages` stream without extra setup.
    lg_tokens = lg_message_tokens()
    rs_tokens = rs_message_tokens()
    results.append(
        {
            "scenario": "messages_stream",
            "rs": rs_tokens,
            "lg": lg_tokens,
            "equivalent": rs_tokens == lg_tokens,
            "bench": {
                "rs": measure(rs_message_tokens),
                "lg": measure(lg_message_tokens),
            },
        }
    )

    # Graph export shape (nodes and static edges, excluding START/END sentinels).
    lg_value = lg_graph_export()
    rs_value = rs_graph_export()
    results.append(
        {
            "scenario": "graph_export",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_graph_export),
                "lg": measure(lg_graph_export),
            },
        }
    )

    # Time travel: replay from an earlier checkpoint.
    lg_value = lg_time_travel()
    rs_value = rs_time_travel()
    results.append(
        {
            "scenario": "time_travel",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_time_travel),
                "lg": measure(lg_time_travel),
            },
        }
    )

    # Send(timeout=...) on async workers.
    lg_failed, lg_message = run_lg_send_timeout()
    rs_failed, rs_message = run_rs_send_timeout()
    results.append(
        {
            "scenario": "send_timeout",
            "rs": {"failed": rs_failed, "contains_timeout": timeout_marker(rs_message)},
            "lg": {"failed": lg_failed, "contains_timeout": timeout_marker(lg_message)},
            "equivalent": (
                lg_failed == rs_failed
                and timeout_marker(lg_message) == timeout_marker(rs_message)
            ),
            "bench": {
                "rs": measure_async(run_rs_send_timeout_async),
                "lg": measure_async(run_lg_send_timeout_async),
            },
        }
    )

    # Two sequential interrupts in one node, resumed with two values.
    lg_value = lg_multi_interrupt()
    rs_value = rs_multi_interrupt()
    results.append(
        {
            "scenario": "multi_interrupt",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_multi_interrupt),
                "lg": measure(lg_multi_interrupt),
            },
        }
    )

    # Snapshot metadata: source and next tasks (step numbering differs: LangGraph
    # counts input checkpoints across the thread, the binding resets per run).
    lg_meta = lg_snapshot_metadata()
    rs_meta = rs_snapshot_metadata()
    results.append(
        {
            "scenario": "snapshot_metadata",
            "rs": rs_meta,
            "lg": lg_meta,
            "equivalent": rs_meta == lg_meta,
            "note": "source/next/step aligned",
            "bench": {
                "rs": measure(rs_snapshot_metadata),
                "lg": measure(lg_snapshot_metadata),
            },
        }
    )

    # Pending writes: a successful parallel branch survives an interrupt in another.
    lg_value = lg_pending_writes()
    rs_value = rs_pending_writes()
    results.append(
        {
            "scenario": "pending_writes",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_pending_writes),
                "lg": measure(lg_pending_writes),
            },
        }
    )

    # Send fan-out.
    lg_graph = lg_send_graph()
    rs_graph = rs_send_graph()
    lg_value = lg_graph.invoke({"log": [], "value": 0})
    rs_value = rs_graph.invoke({"log": [], "value": 0})
    results.append(
        {
            "scenario": "send_fanout",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"log": [], "value": 0})),
                "lg": measure(lambda: lg_graph.invoke({"log": [], "value": 0})),
            },
        }
    )

    # Deferred node runs after regular nodes.
    lg_graph = lg_deferred_graph()
    rs_graph = rs_deferred_graph()
    lg_value = lg_graph.invoke({"log": []})
    rs_value = rs_graph.invoke({"log": []})
    results.append(
        {
            "scenario": "deferred_node",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"log": []})),
                "lg": measure(lambda: lg_graph.invoke({"log": []})),
            },
        }
    )

    # Functional API (@entrypoint / @task).
    lg_graph = lg_functional_graph()
    rs_graph = rs_functional_graph()
    lg_value = lg_graph.invoke({"value": 1})
    rs_value = rs_graph.invoke({"value": 1})
    results.append(
        {
            "scenario": "functional_api",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 1})),
                "lg": measure(lambda: lg_graph.invoke({"value": 1})),
            },
        }
    )

    # In-memory store round trip
    lg_value = lg_store_graph().invoke({})
    rs_value = rs_store_graph().invoke({})
    results.append(
        {
            "scenario": "store_roundtrip",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_store_graph().invoke({})),
                "lg": measure(lambda: lg_store_graph().invoke({})),
            },
        }
    )

    # update_state addressed to a specific pending task.
    lg_value = lg_update_state_task()
    rs_value = rs_update_state_task()
    results.append(
        {
            "scenario": "update_state_task",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(rs_update_state_task),
                "lg": measure(lg_update_state_task),
            },
        }
    )

    # SQLite-backed long-term store round trip.
    lg_store_value = lg_sqlite_store_invoke()
    rs_store_value = rs_sqlite_store_invoke()
    results.append(
        {
            "scenario": "store_sqlite",
            "rs": rs_store_value,
            "lg": lg_store_value,
            "equivalent": rs_store_value == lg_store_value,
            "bench": {
                "rs": measure(rs_sqlite_store_invoke),
                "lg": measure(lg_sqlite_store_invoke),
            },
        }
    )

    # SQLite persistence round trip
    lg_value, rs_value, persistence_bench = persistence_values()
    results.append(
        {
            "scenario": "sqlite_persistence",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": persistence_bench,
        }
    )

    # Async execution
    lg_async = lg_async_linear()
    rs_async = rs_async_linear()
    lg_value = asyncio.run(lg_async.ainvoke({"value": 0}))
    async def run_rs_async():
        return await rs_async.ainvoke({"value": 0})

    rs_value = asyncio.run(run_rs_async())
    results.append(
        {
            "scenario": "async_linear_5",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure_async(
                    lambda: rs_async.ainvoke({"value": 0})
                ),
                "lg": measure_async(
                    lambda: lg_async.ainvoke({"value": 0})
                ),
            },
        }
    )
    return results


def lg_message_tokens():
    from langchain_core.language_models.fake_chat_models import FakeListChatModel

    model = FakeListChatModel(responses=["hello world"])

    def node(state):
        model.invoke("hi")
        return {"text": "done"}

    graph = LgStateGraph(dict)
    graph.add_node("model", node)
    graph.add_edge(START, "model")
    graph.add_edge("model", END)
    chunks = graph.compile().stream({"text": ""}, stream_mode="messages")
    return "".join(chunk[0].content for chunk in chunks if chunk[0].content)


def rs_message_tokens():
    from langchain_core.language_models.fake_chat_models import FakeListChatModel

    model = FakeListChatModel(responses=["hello world"])

    def node(state):
        model.invoke("hi")
        return {"text": "done"}

    graph = rs.StateGraph({"text": "last_value"})
    graph.add_node("model", node)
    graph.set_entry_point("model")
    graph.set_finish_point("model")
    chunks = graph.compile().stream({"text": ""}, stream_mode="messages")
    # v1 message chunks are ``(message, metadata)`` tuples just like LangGraph's; the message
    # itself is a dict here (the binding exposes plain JSON objects).
    parts = []
    for chunk in chunks:
        if not isinstance(chunk, tuple):
            continue
        message = chunk[0]
        content = message.get("content") if isinstance(message, dict) else getattr(message, "content", None)
        if content:
            parts.append(content)
    return "".join(parts)


def _normalize_export(nodes, edges):
    ignored = {"__start__", "__end__"}
    return {
        "nodes": sorted(node for node in nodes if node not in ignored),
        "edges": sorted(
            (source, target)
            for source, target in edges
            if source not in ignored and target not in ignored
        ),
    }


def lg_graph_export():
    graph = LgStateGraph(dict)
    graph.add_node("a", lambda state: {})
    graph.add_node("b", lambda state: {})
    graph.add_edge(START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", END)
    view = graph.compile().get_graph()
    return _normalize_export(
        view.nodes.keys(), [(edge.source, edge.target) for edge in view.edges]
    )


def rs_graph_export():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("a", lambda state: {})
    graph.add_node("b", lambda state: {})
    graph.set_entry_point("a")
    graph.add_edge("a", "b")
    graph.set_finish_point("b")
    view = graph.compile().get_graph().to_dict()
    return _normalize_export(
        [node["id"] for node in view["nodes"]],
        [(edge["source"], edge["target"]) for edge in view["edges"]],
    )


def run_lg_send_timeout():
    return asyncio.run(run_lg_send_timeout_async())


async def run_lg_send_timeout_async():
    async def worker(state):
        await asyncio.sleep(0.2)
        return {"log": [1]}

    def route(state):
        return [LgSend("worker", {"value": 1}, timeout=0.05)]

    graph = LgStateGraph(dict)
    graph.add_node("dispatch", lambda state: {})
    graph.add_node("worker", worker)
    graph.add_conditional_edges("dispatch", route)
    graph.add_edge(START, "dispatch")
    graph.set_finish_point("worker")
    compiled = graph.compile()
    try:
        await compiled.ainvoke({"log": []})
        return False, ""
    except Exception as exc:  # noqa: BLE001
        return True, str(exc)


def run_rs_send_timeout():
    return asyncio.run(run_rs_send_timeout_async())


async def run_rs_send_timeout_async():
    async def worker(state):
        await asyncio.sleep(0.2)
        return {"log": [1]}

    def route(state):
        return [rs.Send("worker", {"value": 1}, timeout=0.05)]

    graph = rs.AsyncStateGraph({"log": "append"})
    graph.add_node("dispatch", lambda state: {})
    graph.add_node("worker", worker)
    graph.add_conditional_edges("dispatch", route)
    graph.set_entry_point("dispatch")
    graph.set_finish_point("worker")
    compiled = graph.compile()
    try:
        await compiled.ainvoke({"log": []})
        return False, ""
    except Exception as exc:  # noqa: BLE001
        return True, str(exc)


_multi_counter = [0]


def lg_multi_interrupt():
    _multi_counter[0] += 1
    thread = f"parity-lg-multi-{_multi_counter[0]}"

    def ask(state):
        first = lg_interrupt("first")
        second = lg_interrupt("second")
        return {"value": first + second}

    graph = LgStateGraph(dict)
    graph.add_node("ask", ask)
    graph.add_edge(START, "ask")
    graph.add_edge("ask", END)
    compiled = graph.compile(checkpointer=LgInMemorySaver())
    config = {"configurable": {"thread_id": thread}}
    try:
        compiled.invoke({"value": 0}, config)
    except Exception:  # noqa: BLE001
        pass
    try:
        compiled.invoke(LgCommand(resume=5), config)
    except Exception:  # noqa: BLE001
        pass
    return compiled.invoke(LgCommand(resume=7), config)


def rs_multi_interrupt():
    _multi_counter[0] += 1
    thread = f"parity-rs-multi-{_multi_counter[0]}"

    def ask(state):
        first = rs.interrupt("first")
        second = rs.interrupt("second")
        return {"value": first + second}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("ask", ask)
    graph.set_entry_point("ask")
    graph.set_finish_point("ask")
    compiled = graph.compile(checkpointer=rs.InMemorySaver())
    try:
        compiled.invoke({"value": 0}, thread_id=thread)
    except Exception:  # noqa: BLE001
        pass
    try:
        compiled.resume(thread, 5)
    except Exception:  # noqa: BLE001
        pass
    return compiled.resume(thread, 7)


def lg_snapshot_metadata():
    graph = LgStateGraph(dict)
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "inc")
    graph.add_edge("inc", END)
    compiled = graph.compile(checkpointer=LgInMemorySaver())
    config = {"configurable": {"thread_id": "parity-lg-meta"}}
    compiled.invoke({"value": 0}, config)
    compiled.invoke({"value": 10}, config)
    snapshot = compiled.get_state(config)
    return {
        "source": snapshot.metadata["source"],
        "next": list(snapshot.next),
        "step": snapshot.metadata["step"],
    }


def rs_snapshot_metadata():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.set_finish_point("inc")
    compiled = graph.compile(checkpointer=rs.InMemorySaver())
    compiled.invoke({"value": 0}, thread_id="parity-rs-meta")
    compiled.invoke({"value": 10}, thread_id="parity-rs-meta")
    snapshot = compiled.get_state("parity-rs-meta")
    return {
        "source": snapshot["metadata"]["source"],
        "next": list(snapshot["next"]),
        "step": snapshot["metadata"]["step"],
    }


def lg_pending_writes():
    saver = LgInMemorySaver()

    def branch_a(state):
        return {"log": ["a"]}

    def branch_b(state):
        return {"log": ["b", lg_interrupt("value")]}

    graph = LgStateGraph(LgPendingState)
    graph.add_node("a", branch_a)
    graph.add_node("b", branch_b)
    graph.add_edge(START, "a")
    graph.add_edge(START, "b")
    graph.add_edge("a", END)
    graph.add_edge("b", END)
    compiled = graph.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "parity-lg-pending"}}
    try:
        compiled.invoke({"log": []}, config)
    except Exception:  # noqa: BLE001
        pass
    return compiled.invoke(LgCommand(resume=5), config)


def rs_pending_writes():
    def branch_a(state):
        return {"log": ["a"]}

    def branch_b(state):
        return {"log": ["b", rs.interrupt("value")]}

    graph = rs.StateGraph({"log": "append"})
    graph.add_node("a", branch_a)
    graph.add_node("b", branch_b)
    graph.add_edge(rs.START, "a")
    graph.add_edge(rs.START, "b")
    graph.add_edge("a", rs.END)
    graph.add_edge("b", rs.END)
    compiled = graph.compile(checkpointer=rs.InMemorySaver())
    try:
        compiled.invoke({"log": []}, thread_id="parity-rs-pending")
    except Exception:  # noqa: BLE001
        pass
    return compiled.resume("parity-rs-pending", 5)


def lg_time_travel():
    graph = LgStateGraph(dict)
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "inc")
    graph.add_edge("inc", END)
    saver = LgInMemorySaver()
    compiled = graph.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "parity-lg-time-travel"}}
    compiled.invoke({"value": 0}, config)
    compiled.invoke({"value": 10}, config)
    target = next(
        snapshot
        for snapshot in compiled.get_state_history(config)
        if snapshot.values.get("value") == 10 and snapshot.next
    )
    return compiled.invoke(None, target.config)


def rs_time_travel():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.set_finish_point("inc")
    compiled = graph.compile(checkpointer=rs.InMemorySaver())
    compiled.invoke({"value": 0}, thread_id="parity-rs-time-travel")
    compiled.invoke({"value": 10}, thread_id="parity-rs-time-travel")
    target = next(
        snapshot
        for snapshot in compiled.get_state_history("parity-rs-time-travel")
        if snapshot["values"].get("value") == 10 and snapshot["next"]
    )
    return compiled.resume_from(
        "parity-rs-time-travel", target["checkpoint_id"], None
    )


def lg_send_graph():
    graph = LgStateGraph(LgSendState)
    graph.add_node("dispatch", lambda state: {})
    graph.add_node("worker", lambda state: {"log": [state["value"]]})
    graph.add_conditional_edges(
        "dispatch",
        lambda state: [
            LgSend("worker", {"value": value}) for value in (1, 2, 3)
        ],
    )
    graph.add_edge(START, "dispatch")
    graph.set_finish_point("worker")
    return graph.compile()


def rs_send_graph():
    graph = rs.StateGraph({"log": "append", "value": "last_value"})
    graph.add_node("dispatch", lambda state: {})
    graph.add_node("worker", lambda state: {"log": [state["value"]]})
    graph.add_conditional_edges(
        "dispatch",
        lambda state: [
            rs.Send("worker", {"value": value}) for value in (1, 2, 3)
        ],
    )
    graph.set_entry_point("dispatch")
    graph.set_finish_point("worker")
    return graph.compile()


def lg_deferred_graph():
    graph = LgStateGraph(LgDeferredState)
    graph.add_node("regular", lambda state: {"log": ["regular"]})
    graph.add_node(
        "deferred", lambda state: {"log": ["deferred"]}, defer=True
    )
    graph.add_edge(START, "regular")
    graph.add_edge(START, "deferred")
    graph.add_edge("regular", END)
    graph.add_edge("deferred", END)
    return graph.compile()


def rs_deferred_graph():
    graph = rs.StateGraph({"log": "append"})
    graph.add_node("regular", lambda state: {"log": ["regular"]})
    graph.add_node(
        "deferred", lambda state: {"log": ["deferred"]}, deferred=True
    )
    graph.set_entry_point("regular")
    graph.add_edge("regular", "deferred")
    return graph.compile()


def lg_functional_graph():
    @lg_task
    def add(x):
        return x + 1

    @lg_entrypoint()
    def workflow(state):
        return {"value": add(state["value"]).result()}

    return workflow


def rs_functional_graph():
    add = rs.task(lambda x: x + 1, name="add")
    return rs.entrypoint(lambda state: {"value": add(state["value"])})


def lg_update_state_task():
    def ask(state):
        lg_interrupt({"question": "value?"})
        return {}

    def finish(state):
        return {}

    graph = LgStateGraph(dict)
    graph.add_node("ask", ask)
    graph.add_node("finish", finish)
    graph.add_edge(START, "ask")
    graph.add_edge("ask", "finish")
    graph.add_edge("finish", END)
    compiled = graph.compile(checkpointer=LgInMemorySaver())
    config = {"configurable": {"thread_id": "parity-lg-task-update"}}
    try:
        compiled.invoke({}, config)
    except Exception:  # noqa: BLE001
        pass
    task = compiled.get_state(config).tasks[0]
    compiled.update_state(config, {"value": 5}, task_id=task.id)
    snapshot = compiled.get_state(config)
    return {"value": snapshot.values.get("value"), "next": list(snapshot.next)}


def rs_update_state_task():
    def ask(state):
        rs.interrupt({"question": "value?"})
        return {}

    def finish(state):
        return {}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("ask", ask)
    graph.add_node("finish", finish)
    graph.set_entry_point("ask")
    graph.add_edge("ask", "finish")
    graph.set_finish_point("finish")
    compiled = graph.compile(checkpointer=rs.InMemorySaver())
    try:
        compiled.invoke({}, thread_id="parity-rs-task-update")
    except Exception:  # noqa: BLE001
        pass
    task = compiled.get_state("parity-rs-task-update")["tasks"][0]
    compiled.update_state(
        "parity-rs-task-update", {"value": 5}, task_id=task.id
    )
    snapshot = compiled.get_state("parity-rs-task-update")
    return {"value": snapshot["values"].get("value"), "next": list(snapshot["next"])}


def lg_sqlite_store_invoke():
    import sqlite3

    from langgraph.store.sqlite import SqliteStore

    directory = Path(tempfile.mkdtemp())
    connection = sqlite3.connect(
        directory / "store.sqlite", check_same_thread=False, isolation_level=None
    )
    store = SqliteStore(connection)
    store.setup()

    def write(state):
        store = lg_get_store()
        store.put(("parity",), "key", {"value": 7})
        return {"value": store.get(("parity",), "key").value["value"]}

    graph = LgStateGraph(dict)
    graph.add_node("write", write)
    graph.add_edge(START, "write")
    graph.add_edge("write", END)
    return graph.compile(store=store).invoke({})


def rs_sqlite_store_invoke():
    directory = Path(tempfile.mkdtemp())
    store = rs.SqliteStore(str(directory / "store.sqlite"))

    def write(state):
        store = rs.get_store()
        store.put(("parity",), "key", {"value": 7})
        return {"value": store.get(("parity",), "key").value["value"]}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("write", write)
    graph.set_entry_point("write")
    graph.set_finish_point("write")
    return graph.compile(store=store).invoke({})


def lg_store_graph():
    graph = LgStateGraph(dict)
    store = LgInMemoryStore()

    def write(state):
        lg_get_store().put(("parity",), "key", {"value": 7})
        item = lg_get_store().get(("parity",), "key")
        return {"value": item.value["value"]}

    graph.add_node("write", write)
    graph.add_edge(START, "write")
    graph.add_edge("write", END)
    return graph.compile(store=store)


def rs_store_graph():
    graph = rs.StateGraph({"value": "last_value"})
    store = rs.InMemoryStore()

    def write(state):
        rs.get_store().put(("parity",), "key", {"value": 7})
        item = rs.get_store().get(("parity",), "key")
        return {"value": item.value["value"]}

    graph.add_node("write", write)
    graph.set_entry_point("write")
    graph.set_finish_point("write")
    return graph.compile(store=store)


def persistence_values():
    directory = Path(tempfile.mkdtemp())
    lg_path = directory / "lg.sqlite"
    rs_path = directory / "rs.sqlite"

    lg_graph = LgStateGraph(dict)
    lg_graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    lg_graph.add_edge(START, "inc")
    lg_graph.add_edge("inc", END)
    lg_conn = sqlite3.connect(lg_path, check_same_thread=False)
    lg_compiled = lg_graph.compile(
        checkpointer=_lg_sqlite_saver(lg_conn)
    )
    lg_config = {"configurable": {"thread_id": "parity-persist"}}
    lg_compiled.invoke({"value": 0}, lg_config)
    lg_value = lg_compiled.get_state(lg_config).values

    rs_graph = rs.StateGraph({"value": "last_value"})
    rs_graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    rs_graph.set_entry_point("inc")
    rs_graph.set_finish_point("inc")
    rs_compiled = rs_graph.compile(checkpointer=rs.SqliteSaver(str(rs_path)))
    rs_compiled.invoke({"value": 0}, thread_id="parity-persist")
    rs_value = rs_compiled.get_state("parity-persist")["values"]

    bench = {
        "rs": measure(
            lambda: rs_compiled.invoke(
                {"value": 0}, thread_id="parity-persist-bench"
            )
        ),
        "lg": measure(
            lambda: lg_compiled.invoke(
                {"value": 0},
                {"configurable": {"thread_id": "parity-persist-bench"}},
            )
        ),
    }
    lg_conn.close()
    return dict(lg_value), rs_value, bench


_interrupt_counter = [0]


def interrupt_bench(graph, prefix, use_lg):
    _interrupt_counter[0] += 1
    thread = f"{prefix}-interrupt-bench-{_interrupt_counter[0]}"
    if use_lg:
        config = {"configurable": {"thread_id": thread}}
        try:
            graph.invoke({"value": 0}, config)
        except Exception:  # noqa: BLE001
            pass
        return graph.invoke(LgCommand(resume=5), config)
    try:
        graph.invoke({"value": 0}, thread_id=thread)
    except Exception:  # noqa: BLE001
        pass
    return graph.resume(thread, 5)


def _lg_sqlite_saver(connection):
    from langgraph.checkpoint.sqlite import SqliteSaver

    return SqliteSaver(connection)


def _cache_sqlite_pair():
    directory = Path(tempfile.mkdtemp())
    return directory / "lg-cache.sqlite", directory / "rs-cache.sqlite"


def lg_sqlite_cache_invoke():
    from langgraph.cache.sqlite import SqliteCache

    directory = Path(tempfile.mkdtemp())
    cache = SqliteCache(path=str(directory / "cache.sqlite"))
    calls = {"count": 0}

    def work(state):
        calls["count"] += 1
        return {"value": state["value"] + 1}

    graph = LgStateGraph(dict)
    graph.add_node("work", work, cache_policy=LgCachePolicy(ttl=60))
    graph.add_edge(START, "work")
    graph.add_edge("work", END)
    compiled = graph.compile(cache=cache)
    compiled.invoke({"value": 0})
    return compiled.invoke({"value": 0})


def rs_sqlite_cache_invoke():
    directory = Path(tempfile.mkdtemp())
    cache = rs.SqliteCache(str(directory / "cache.sqlite"))
    calls = {"count": 0}

    def work(state):
        calls["count"] += 1
        return {"value": state["value"] + 1}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("work", work, cache_policy=rs.CachePolicy(ttl=60))
    graph.set_entry_point("work")
    graph.set_finish_point("work")
    compiled = graph.compile(cache=cache)
    compiled.invoke({"value": 0})
    return compiled.invoke({"value": 0})


def sqlite_cache_values():
    lg_value = lg_sqlite_cache_invoke()
    rs_value = rs_sqlite_cache_invoke()
    return lg_value, rs_value


def lg_command_graph():
    graph = LgStateGraph(LgCommandState)
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(START, "inc")
    graph.add_edge("inc", END)
    return graph.compile()


def lg_command_goto_graph():
    graph = LgStateGraph(LgCommandState)
    graph.add_node("seed", lambda state: {"seeded": 1})
    graph.add_node("target", lambda state: {"value": 99})
    graph.add_edge(START, "seed")
    graph.add_edge("seed", "target")
    graph.add_edge("target", END)
    return graph.compile()


def rs_command_goto_graph():
    graph = rs.StateGraph({"value": "last_value", "seeded": "last_value"})
    graph.add_node("seed", lambda state: {"seeded": 1})
    graph.add_node("target", lambda state: {"value": 99})
    graph.set_entry_point("seed")
    graph.add_edge("seed", "target")
    graph.set_finish_point("target")
    return graph.compile()


def rs_command_graph():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.set_finish_point("inc")
    return graph.compile()


def lg_error_handler_graph():
    graph = LgStateGraph(dict)
    graph.add_node(
        "work",
        lambda state: (_ for _ in ()).throw(RuntimeError("boom")),
        error_handler=lambda state: {"value": -1},
    )
    graph.add_edge(START, "work")
    graph.add_edge("work", END)
    return graph.compile()


def rs_error_handler_graph():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node(
        "work",
        lambda state: (_ for _ in ()).throw(RuntimeError("boom")),
        error_handler="fallback",
    )
    graph.add_node("fallback", lambda state: {"value": -1})
    graph.set_entry_point("work")
    graph.set_finish_point("fallback")
    return graph.compile()


def lg_failing_graph():
    graph = LgStateGraph(dict)
    graph.add_node(
        "boom", lambda state: (_ for _ in ()).throw(RuntimeError("boom"))
    )
    graph.add_edge(START, "boom")
    graph.add_edge("boom", END)
    return graph.compile()


def rs_failing_graph():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node(
        "boom", lambda state: (_ for _ in ()).throw(RuntimeError("boom"))
    )
    graph.set_entry_point("boom")
    graph.set_finish_point("boom")
    return graph.compile()


def raise_check(graph, is_lg):
    try:
        if is_lg:
            graph.invoke({"value": 0})
        else:
            graph.invoke({"value": 0})
        return False, ""
    except Exception as exc:  # noqa: BLE001
        return True, str(exc)


def timeout_marker(message):
    lowered = message.lower()
    return "timeout" in lowered or "timed out" in lowered


def run_lg_timeout():
    return asyncio.run(run_lg_timeout_async())


async def run_lg_timeout_async():
    async def slow(state):
        await asyncio.sleep(0.2)
        return {"value": 1}

    graph = LgStateGraph(dict)
    graph.add_node(
        "slow", slow, timeout=LgTimeoutPolicy(run_timeout=0.02)
    )
    graph.add_edge(START, "slow")
    graph.add_edge("slow", END)
    compiled = graph.compile()
    try:
        await compiled.ainvoke({"value": 0})
        return False, ""
    except Exception as exc:  # noqa: BLE001
        return True, str(exc)


def run_rs_timeout():
    return asyncio.run(run_rs_timeout_async())


async def run_rs_timeout_async():
    async def slow(state):
        await asyncio.sleep(0.2)
        return {"value": 1}

    graph = rs.AsyncStateGraph({"value": "last_value"})
    graph.add_node(
        "slow", slow, timeout=rs.TimeoutPolicy(run_timeout=0.02)
    )
    graph.set_entry_point("slow")
    graph.set_finish_point("slow")
    try:
        await graph.compile().ainvoke({"value": 0})
        return False, ""
    except Exception as exc:  # noqa: BLE001
        return True, str(exc)


def lg_cache_graph():
    calls = {"count": 0}

    def work(state):
        calls["count"] += 1
        return {"value": state["value"] + 1}

    graph = LgStateGraph(dict)
    graph.add_node("work", work, cache_policy=LgCachePolicy(ttl=60))
    graph.add_edge(START, "work")
    graph.add_edge("work", END)
    return graph.compile(cache=LgCache()), lambda: calls["count"]


def rs_cache_graph():
    calls = {"count": 0}

    def work(state):
        calls["count"] += 1
        return {"value": state["value"] + 1}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("work", work, cache_policy=rs.CachePolicy(ttl=60))
    graph.set_entry_point("work")
    graph.set_finish_point("work")
    return graph.compile(cache=rs.InMemoryCache()), lambda: calls["count"]


def lg_managed_graph():
    graph = LgStateGraph(LgManagedState)
    graph.add_node(
        "inspect",
        lambda state: {
            "value": f"{state['remaining_steps']}/{state['is_last_step']}"
        },
    )
    graph.add_edge(START, "inspect")
    graph.add_edge("inspect", END)
    return graph.compile()


def rs_managed_graph():
    graph = rs.StateGraph({"value": "last_value"}, managed_values=True)
    graph.add_node(
        "inspect",
        lambda state: {
            "value": f"{state['remaining_steps']}/{state['is_last_step']}"
        },
    )
    graph.set_entry_point("inspect")
    graph.set_finish_point("inspect")
    return graph.compile(recursion_limit=5)


def lg_retry_graph():
    calls = {"count": 0}

    def flaky(state):
        calls["count"] += 1
        if calls["count"] < 3:
            raise ValueError("transient")
        return {"value": 7}

    graph = LgStateGraph(dict)
    graph.add_node(
        "flaky",
        flaky,
        retry_policy=LgRetryPolicy(
            max_attempts=3, initial_interval=0.001, backoff_factor=1.0,
            retry_on=Exception,
        ),
    )
    graph.add_edge(START, "flaky")
    graph.add_edge("flaky", END)
    return graph.compile(), lambda: calls["count"], calls


def rs_retry_graph():
    calls = {"count": 0}

    def flaky(state):
        calls["count"] += 1
        if calls["count"] < 3:
            raise ValueError("transient")
        return {"value": 7}

    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node(
        "flaky",
        flaky,
        retry_policy=rs.RetryPolicy(
            max_attempts=3, initial_interval=0.001, backoff_factor=1.0,
            retry_on=["transient"],
        ),
    )
    graph.set_entry_point("flaky")
    graph.set_finish_point("flaky")
    return graph.compile(), lambda: calls["count"], calls


def run_checkpoint_scenarios() -> list[dict]:
    results = []

    lg_graph, rs_graph = lg_interrupt_graph(), rs_interrupt_graph()
    lg_thread = {"configurable": {"thread_id": "parity-lg"}}
    lg_error = None
    try:
        lg_graph.invoke({"value": 0}, lg_thread)
    except Exception as exc:  # noqa: BLE001
        lg_error = type(exc).__name__
    rs_error = None
    try:
        rs_graph.invoke({"value": 0}, thread_id="parity-rs")
    except Exception as exc:  # noqa: BLE001
        rs_error = type(exc).__name__
    lg_value = lg_graph.invoke(LgCommand(resume=5), lg_thread)
    rs_value = rs_graph.resume("parity-rs", 5)
    results.append(
        {
            "scenario": "interrupt_resume",
            "rs": {"error": rs_error, "value": rs_value},
            "lg": {"error": lg_error, "value": lg_value},
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: interrupt_bench(rs_graph, "rs", False)),
                "lg": measure(lambda: interrupt_bench(lg_graph, "lg", True)),
            },
        }
    )

    lg_graph, rs_graph = lg_update_state(), rs_update_state()
    lg_thread = {"configurable": {"thread_id": "parity-lg-update"}}
    lg_graph.invoke({"value": 0}, lg_thread)
    lg_state = lg_graph.update_state(lg_thread, {"value": 42})
    rs_graph.invoke({"value": 0}, thread_id="parity-rs-update")
    rs_state = rs_graph.update_state("parity-rs-update", {"value": 42})
    lg_values = dict(lg_graph.get_state(lg_thread).values)
    # Both engines return the new checkpoint's config; the state is read back with `get_state`.
    rs_values = dict(rs_graph.get_state("parity-rs-update").values)
    results.append(
        {
            "scenario": "update_state",
            "rs": {"values": rs_values, "config": sorted(rs_state)},
            "lg": {"values": lg_values, "config": sorted(lg_state)},
            "equivalent": rs_values == lg_values and sorted(rs_state) == sorted(lg_state),
            "bench": {
                "rs": measure(
                    lambda: (
                        rs_graph.invoke(
                            {"value": 0}, thread_id="parity-rs-update-bench"
                        ),
                        rs_graph.update_state(
                            "parity-rs-update-bench", {"value": 42}
                        ),
                    )
                ),
                "lg": measure(
                    lambda: (
                        lg_graph.invoke(
                            {"value": 0},
                            {"configurable": {"thread_id": "parity-lg-update-bench"}},
                        ),
                        lg_graph.update_state(
                            {"configurable": {"thread_id": "parity-lg-update-bench"}},
                            {"value": 42},
                        ),
                    )
                ),
            },
        }
    )

    lg_graph, rs_graph = lg_update_state(), rs_update_state()
    lg_thread = {"configurable": {"thread_id": "parity-lg-history"}}
    lg_graph.invoke({"value": 0}, lg_thread)
    lg_graph.invoke({"value": 0}, lg_thread)
    rs_graph.invoke({"value": 0}, thread_id="parity-rs-history")
    rs_graph.invoke({"value": 0}, thread_id="parity-rs-history")
    lg_history = list(lg_graph.get_state_history(lg_thread))
    rs_history = list(rs_graph.get_state_history("parity-rs-history"))
    results.append(
        {
            "scenario": "checkpoint_history",
            "rs": len(rs_history),
            "lg": len(lg_history),
            "equivalent": len(rs_history) == len(lg_history),
            "note": "counts match after aligning input-checkpoint creation",
            "bench": {
                "rs": measure(
                    lambda: (
                        rs_graph.invoke(
                            {"value": 0}, thread_id="parity-rs-history-bench"
                        ),
                        rs_graph.get_state_history("parity-rs-history-bench"),
                    )
                ),
                "lg": measure(
                    lambda: (
                        lg_graph.invoke(
                            {"value": 0},
                            {"configurable": {"thread_id": "parity-lg-history-bench"}},
                        ),
                        list(
                            lg_graph.get_state_history(
                                {"configurable": {"thread_id": "parity-lg-history-bench"}}
                            )
                        ),
                    )
                ),
            },
        }
    )
    return results


def lg_subgraph_interrupt_graph():
    saver = LgInMemorySaver()
    child = LgStateGraph(dict)
    child.add_node(
        "ask",
        lambda state: {"value": state.get("value", 0) + lg_interrupt("delta")},
    )
    child.add_edge(START, "ask")
    child.add_edge("ask", END)
    parent = LgStateGraph(dict)
    parent.add_node("child", child.compile(checkpointer=saver))
    parent.add_edge(START, "child")
    parent.add_edge("child", END)
    return parent.compile(checkpointer=saver)


def rs_subgraph_interrupt_graph():
    saver = rs.InMemorySaver()
    child = rs.StateGraph({"value": "last_value"})
    child.add_node(
        "ask",
        lambda state: {"value": state.get("value", 0) + rs.interrupt("delta")},
    )
    child.set_entry_point("ask")
    child.set_finish_point("ask")
    child_compiled = child.compile(checkpointer=saver)
    parent = rs.StateGraph({"value": "last_value"})
    parent.add_subgraph("child", child_compiled)
    parent.set_entry_point("child")
    parent.set_finish_point("child")
    return parent.compile(checkpointer=saver)


def run_command_parent_scenario() -> list[dict]:
    lg_child = LgStateGraph(LgCommandState)
    lg_child.add_node(
        "jump",
        lambda state: LgCommand(
            update={"value": 100},
            goto="parent_after",
            graph=LgCommand.PARENT,
        ),
    )
    lg_child.add_edge(START, "jump")
    lg_parent = LgStateGraph(LgCommandState)
    lg_parent.add_node("child", lg_child.compile())
    lg_parent.add_node(
        "parent_after", lambda state: {"value": state["value"] + 1}
    )
    lg_parent.add_edge(START, "child")
    lg_parent.add_edge("child", "parent_after")
    lg_parent.add_edge("parent_after", END)
    lg_compiled = lg_parent.compile()

    rs_child = rs.StateGraph({"value": "last_value"})
    rs_child.add_node(
        "jump",
        lambda state: rs.Command(
            update={"value": 100},
            goto="parent_after",
            graph=rs.Command.PARENT,
        ),
    )
    rs_child.set_entry_point("jump")
    rs_parent = rs.StateGraph({"value": "last_value"})
    rs_parent.add_subgraph("child", rs_child.compile())
    rs_parent.add_node(
        "parent_after", lambda state: {"value": state["value"] + 1}
    )
    rs_parent.set_entry_point("child")
    rs_parent.add_edge("child", "parent_after")
    rs_parent.set_finish_point("parent_after")
    rs_compiled = rs_parent.compile()

    lg_value = lg_compiled.invoke({"value": 0})
    rs_value = rs_compiled.invoke({"value": 0})
    return [
        {
            "scenario": "command_parent",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_compiled.invoke({"value": 0})),
                "lg": measure(lambda: lg_compiled.invoke({"value": 0})),
            },
        }
    ]


def run_subgraph_interrupt_scenario() -> list[dict]:
    lg_graph = lg_subgraph_interrupt_graph()
    rs_graph = rs_subgraph_interrupt_graph()
    lg_thread = {"configurable": {"thread_id": "parity-lg-subgraph-int"}}
    try:
        lg_graph.invoke({"value": 0}, lg_thread)
        lg_error = None
    except Exception as exc:  # noqa: BLE001
        lg_error = type(exc).__name__
    try:
        rs_graph.invoke({"value": 0}, thread_id="parity-rs-subgraph-int")
        rs_error = None
    except Exception as exc:  # noqa: BLE001
        rs_error = type(exc).__name__
    lg_value = lg_graph.invoke(LgCommand(resume=5), lg_thread)
    rs_value = rs_graph.resume("parity-rs-subgraph-int", 5)
    return [
        {
            "scenario": "subgraph_interrupt",
            "rs": {"error": rs_error, "value": rs_value},
            "lg": {"error": lg_error, "value": lg_value},
            "equivalent": lg_value == rs_value,
            "bench": {
                "rs": measure(
                    lambda: interrupt_bench(rs_graph, "rs-subgraph", False)
                ),
                "lg": measure(
                    lambda: interrupt_bench(lg_graph, "lg-subgraph", True)
                ),
            },
        }
    ]


def run_remote_store_scenario() -> list[dict]:
    """Redis/Postgres store parity, enabled through the same PARITY_* env vars."""
    results = []
    postgres_url = os.environ.get("PARITY_POSTGRES_URL")
    if postgres_url:
        try:
            from langgraph.store.postgres import PostgresStore

            with PostgresStore.from_conn_string(postgres_url) as lg_store:
                lg_store.setup()
                lg_value = lg_store_invoke(lg_store, True)
                lg_bench = measure(lambda: lg_store_invoke(lg_store, True))
            rs_store = rs.PostgresStore(postgres_url)
            rs_value = lg_store_invoke(rs_store, False)
            results.append(
                {
                    "scenario": "store_postgres",
                    "rs": rs_value,
                    "lg": lg_value,
                    "equivalent": rs_value == lg_value,
                    "bench": {
                        "rs": measure(lambda: lg_store_invoke(rs_store, False)),
                        "lg": lg_bench,
                    },
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append(
                {
                    "scenario": "store_postgres",
                    "rs": None,
                    "lg": None,
                    "equivalent": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )

    redis_url = os.environ.get("PARITY_REDIS_URL")
    if redis_url:
        try:
            from langgraph.store.redis import RedisStore

            with RedisStore.from_conn_string(redis_url) as lg_store:
                lg_store.setup()
                lg_value = lg_store_invoke(lg_store, True)
            rs_store = rs.RedisStore(redis_url)
            rs_value = lg_store_invoke(rs_store, False)
            results.append(
                {
                    "scenario": "store_redis",
                    "rs": rs_value,
                    "lg": lg_value,
                    "equivalent": rs_value == lg_value,
                    "bench": {
                        "rs": measure(lambda: lg_store_invoke(rs_store, False)),
                        "lg": measure(lambda: lg_store_invoke(lg_store, True)),
                    },
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append(
                {
                    "scenario": "store_redis",
                    "rs": None,
                    "lg": None,
                    "equivalent": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
    return results


def lg_store_invoke(store, use_lg):
    if use_lg:
        def write(state):
            current = lg_get_store()
            current.put(("parity",), "key", {"value": 9})
            return {"value": current.get(("parity",), "key").value["value"]}

        graph = LgStateGraph(dict)
    else:
        def write(state):
            current = rs.get_store()
            current.put(("parity",), "key", {"value": 9})
            return {"value": current.get(("parity",), "key")["value"]}

        graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("write", write)
    if use_lg:
        graph.add_edge(START, "write")
        graph.add_edge("write", END)
    else:
        graph.set_entry_point("write")
        graph.set_finish_point("write")
    return graph.compile(store=store).invoke({})


def run_remote_persistence_scenario() -> list[dict]:
    """Redis/Postgres parity, enabled through PARITY_POSTGRES_URL / PARITY_REDIS_URL."""
    results = []
    postgres_url = os.environ.get("PARITY_POSTGRES_URL")
    if postgres_url:
        try:
            from langgraph.checkpoint.postgres import PostgresSaver

            with PostgresSaver.from_conn_string(postgres_url) as lg_saver:
                lg_saver.setup()
                lg_compiled = lg_linear_graph_small().compile(
                    checkpointer=lg_saver
                )
                lg_compiled.invoke(
                    {"value": 0},
                    {"configurable": {"thread_id": "parity-lg-pg"}},
                )
                lg_value = lg_compiled.get_state(
                    {"configurable": {"thread_id": "parity-lg-pg"}}
                ).values
                lg_bench = measure(
                    lambda: lg_compiled.invoke(
                        {"value": 0},
                        {"configurable": {"thread_id": "parity-lg-pg-bench"}},
                    )
                )
            rs_saver = rs.PostgresSaver(postgres_url)
            rs_compiled = rs_linear_graph_small().compile(checkpointer=rs_saver)
            rs_compiled.invoke({"value": 0}, thread_id="parity-rs-pg")
            rs_value = rs_compiled.get_state("parity-rs-pg")["values"]
            rs_bench = measure(
                lambda: rs_compiled.invoke(
                    {"value": 0}, thread_id="parity-rs-pg-bench"
                )
            )
            results.append(
                {
                    "scenario": "postgres_persistence",
                    "rs": rs_value,
                    "lg": dict(lg_value),
                    "equivalent": rs_value == dict(lg_value),
                    "bench": {"rs": rs_bench, "lg": lg_bench},
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append(
                {
                    "scenario": "postgres_persistence",
                    "rs": None,
                    "lg": None,
                    "equivalent": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )

    redis_url = os.environ.get("PARITY_REDIS_URL")
    if redis_url:
        try:
            from langgraph.checkpoint.redis import RedisSaver

            lg_saver = RedisSaver(redis_url=redis_url)
            lg_saver.setup()
            lg_compiled = lg_linear_graph_small().compile(checkpointer=lg_saver)
            lg_compiled.invoke(
                {"value": 0},
                {"configurable": {"thread_id": "parity-lg-redis"}},
            )
            lg_value = lg_compiled.get_state(
                {"configurable": {"thread_id": "parity-lg-redis"}}
            ).values
            lg_bench = measure(
                lambda: lg_compiled.invoke(
                    {"value": 0},
                    {"configurable": {"thread_id": "parity-lg-redis-bench"}},
                )
            )
            rs_saver = rs.RedisSaver(redis_url)
            rs_compiled = rs_linear_graph_small().compile(checkpointer=rs_saver)
            rs_compiled.invoke({"value": 0}, thread_id="parity-rs-redis")
            rs_value = rs_compiled.get_state("parity-rs-redis")["values"]
            rs_bench = measure(
                lambda: rs_compiled.invoke(
                    {"value": 0}, thread_id="parity-rs-redis-bench"
                )
            )
            results.append(
                {
                    "scenario": "redis_persistence",
                    "rs": rs_value,
                    "lg": dict(lg_value),
                    "equivalent": rs_value == dict(lg_value),
                    "bench": {"rs": rs_bench, "lg": lg_bench},
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append(
                {
                    "scenario": "redis_persistence",
                    "rs": None,
                    "lg": None,
                    "equivalent": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
    return results


def lg_linear_graph_small():
    graph = LgStateGraph(dict)
    graph.add_node("inc", lambda state: {"value": state.get("value", 0) + 1})
    graph.add_edge(START, "inc")
    graph.add_edge("inc", END)
    return graph


def rs_linear_graph_small():
    graph = rs.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.set_entry_point("inc")
    graph.set_finish_point("inc")
    return graph


def run_subgraph_scenario() -> list[dict]:
    lg_graph, rs_graph = lg_subgraph(), rs_subgraph()
    lg_value = lg_graph.invoke({"value": 1})
    rs_value = rs_graph.invoke({"value": 1})
    return [
        {
            "scenario": "subgraph",
            "rs": rs_value,
            "lg": lg_value,
            "equivalent": rs_value == lg_value,
            "bench": {
                "rs": measure(lambda: rs_graph.invoke({"value": 1})),
                "lg": measure(lambda: lg_graph.invoke({"value": 1})),
            },
        }
    ]


def main() -> None:
    results = []
    for runner in (
        run_linear_scenarios,
        run_parallel_interrupt_scenario,
        run_subgraph_updates_scenario,
        run_task_triggers_scenario,
        run_bulk_update_scenario,
        run_update_state_as_node_scenario,
        run_message_stream_scenario,
        run_durability_pause_scenario,
        run_debug_stream_scenario,
        run_error_handler_scenario,
        run_graph_export_scenario,
        run_task_id_shape_scenario,
        run_multi_resume_scenario,
        run_send_interrupt_scenario,
        run_events_v2_scenario,
        run_command_graph_scenario,
        run_tool_error_scenario,
        run_validation_node_scenario,
        run_wrap_tool_call_scenario,
        run_tasks_stream_scenario,
        run_subgraph_stream_scenario,
        run_message_token_scenario,
        run_react_agent_loop_scenario,
        run_snapshot_shape_scenario,
        run_snapshot_objects_scenario,
        run_policy_surface_scenario,
        run_store_surface_scenario,
        run_saver_surface_scenario,
        run_retry_on_scenario,
        run_subgraph_debug_scenario,
        run_tool_runtime_scenario,
        run_validation_error_scenario,
        run_deprecation_scenario,
        run_no_checkpointer_scenario,
        run_drawing_scenario,
        run_context_schema_scenario,
        run_python_state_scenario,
        run_unknown_channel_scenario,
        run_store_item_scenario,
        run_delta_history_scenario,
        run_audit_regressions_scenario,
        run_message_ids_scenario,
        run_incremental_stream_scenario,
        run_task_result_scenario,
        run_single_mode_list_scenario,
        run_remove_message_scenario,
        run_message_mutation_scenario,
        run_add_messages_function_scenario,
        run_interrupt_schema_scenario,
        run_interrupt_validation_scenario,
        run_interrupt_object_scenario,
        run_checkpoint_shape_scenario,
        run_stream_events_scenario,
        run_subgraph_events_scenario,
        run_error_types_scenario,
        run_checkpoint_history_scenario,
        run_defer_scenario,
        run_tool_interrupt_scenario,
        run_node_exception_scenario,
        run_failed_task_scenario,
        run_get_config_scenario,
        run_react_helper_scenario,
        run_message_objects_scenario,
        run_saver_surface_scenario,
        run_subgraph_interrupt_scenario,
        run_reducer_scenario,
        run_big_state_scenario,
        run_checkpoint_scenarios,
        run_subgraph_scenario,
        run_subgraph_interrupt_scenario,
        run_command_parent_scenario,
        run_remote_persistence_scenario,
        run_remote_store_scenario,
    ):
        try:
            results.extend(runner())
        except Exception as exc:  # noqa: BLE001
            results.append(
                {
                    "scenario": runner.__name__,
                    "rs": None,
                    "lg": None,
                    "equivalent": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )

    failures = [
        item
        for item in results
        if not item["equivalent"] and "known_difference" not in item
    ]
    (HERE / "parity_results.json").write_text(
        json.dumps(results, indent=2) + "\n", encoding="utf-8"
    )

    lines = [
        "# Behavior / performance parity",
        "",
        "Generated by `python benchmarks/parity.py`.",
        "",
        "| Scenario | Equivalent | rs ns/op | lg ns/op | rs speedup |",
        "| --- | --- | ---: | ---: | ---: |",
    ]
    for item in results:
        bench = item.get("bench")
        status = "yes" if item["equivalent"] else ("known" if item.get("known_difference") else "no")
        if bench:
            rs_ns = bench["rs"]["ns_per_op"]
            lg_ns = bench["lg"]["ns_per_op"]
            speedup = f"{lg_ns / rs_ns:.2f}x" if rs_ns else "n/a"
            lines.append(
                f"| {item['scenario']} | {status} | "
                f"{rs_ns:.0f} | {lg_ns:.0f} | {speedup} |"
            )
        else:
            lines.append(
                f"| {item['scenario']} | {status} | - | - | - |"
            )
    (HERE / "PARITY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    print("\n".join(lines))
    equivalent = sum(1 for item in results if item["equivalent"])
    known = sum(1 for item in results if not item["equivalent"] and "known_difference" in item)
    print(f"\n{equivalent}/{len(results)} scenarios equivalent ({known} known differences)")
    for failure in failures:
        print("MISMATCH:", json.dumps(failure, default=str))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()