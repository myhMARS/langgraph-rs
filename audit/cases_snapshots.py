"""State snapshot, history, update_state and time-travel parity cases."""
from __future__ import annotations

import asyncio

from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class SnapState(TypedDict, total=False):
    value: int
    log: Annotated[list, lambda left, right: left + right]


def _cfg(tag):
    return {"configurable": {"thread_id": tag}}


def _linear(engine, nodes=None, *, saver=True):
    nodes = nodes or [
        ("a", lambda state: {"value": 1, "log": ["a"]}),
        ("b", lambda state: {"value": state["value"] + 1, "log": ["b"]}),
    ]
    graph = engine.StateGraph(SnapState)
    for name, fn in nodes:
        graph.add_node(name, fn)
    graph.add_edge(engine.START, nodes[0][0])
    for (left, _), (right, _) in zip(nodes, nodes[1:]):
        graph.add_edge(left, right)
    graph.add_edge(nodes[-1][0], engine.END)
    return graph.compile(checkpointer=engine.InMemorySaver() if saver else None)


@case("snapshot: an empty thread", "snapshots")
def empty_thread(engine):
    app = _linear(engine)
    return observe.snapshot(app.get_state(_cfg("snap-empty")))


@case("snapshot: after a linear run", "snapshots")
def after_run(engine):
    app = _linear(engine)
    cfg = _cfg("snap-run")
    app.invoke({"value": 0, "log": []}, cfg)
    return {
        "state": observe.snapshot(app.get_state(cfg)),
        "history": observe.history(app, cfg),
    }


@case("snapshot: history honours limit and before", "snapshots")
def history_limit_before(engine):
    app = _linear(engine, [
        ("a", lambda state: {"value": 1}),
        ("b", lambda state: {"value": 2}),
        ("c", lambda state: {"value": 3}),
    ])
    cfg = _cfg("snap-limit")
    app.invoke({"value": 0}, cfg)
    history = list(app.get_state_history(cfg))
    limited = [observe.snapshot(s) for s in app.get_state_history(cfg, limit=2)]
    third = history[2].config
    before = [observe.snapshot(s) for s in app.get_state_history(cfg, before=third)]
    return {"limited": limited, "before_third": before}


@case("snapshot: history filter by metadata", "snapshots")
def history_filter(engine):
    app = _linear(engine)
    cfg = _cfg("snap-filter")
    app.invoke({"value": 0}, cfg)
    filtered = [
        observe.snapshot(s)
        for s in app.get_state_history(cfg, filter={"source": "input"})
    ]
    return filtered


@case("snapshot: read a specific checkpoint", "snapshots")
def read_checkpoint(engine):
    app = _linear(engine)
    cfg = _cfg("snap-read")
    app.invoke({"value": 0}, cfg)
    history = list(app.get_state_history(cfg))
    target = history[1]
    return observe.snapshot(app.get_state(target.config))


@case("snapshot: replay from an old checkpoint", "snapshots")
def replay_from_checkpoint(engine):
    app = _linear(engine)
    cfg = _cfg("snap-replay")
    app.invoke({"value": 0}, cfg)
    history = list(app.get_state_history(cfg))
    target = history[1].config
    result = app.invoke(None, target)
    return {
        "result": observe.value(result),
        "state": observe.snapshot(app.get_state(target)),
        "history": observe.history(app, target),
    }


@case("snapshot: update_state infers as_node", "snapshots")
def update_infer_node(engine):
    app = _linear(engine)
    cfg = _cfg("snap-update-infer")
    app.invoke({"value": 0}, cfg)
    app.update_state(cfg, {"value": 10})
    return observe.snapshot(app.get_state(cfg))


@case("snapshot: update_state with as_node", "snapshots")
def update_as_node(engine):
    app = _linear(engine)
    cfg = _cfg("snap-update-node")
    app.invoke({"value": 0}, cfg)
    app.update_state(cfg, {"value": 10}, as_node="a")
    return observe.snapshot(app.get_state(cfg))


@case("snapshot: update_state on an empty thread", "snapshots")
def update_empty_thread(engine):
    app = _linear(engine)
    cfg = _cfg("snap-update-empty")
    app.update_state(cfg, {"value": 5})
    return {
        "state": observe.snapshot(app.get_state(cfg)),
        "history": observe.history(app, cfg),
    }


@case("snapshot: update_state with a pending task id", "snapshots")
def update_task_id(engine):
    def node(state):
        return {"value": engine.interrupt("question")}

    graph = engine.StateGraph(SnapState)
    graph.add_node("ask", node)
    graph.add_edge(engine.START, "ask")
    graph.add_edge("ask", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("snap-update-task")
    app.invoke({"value": 0}, cfg)
    task = app.get_state(cfg).tasks[0]
    app.update_state(cfg, {"value": 7}, task_id=task.id)
    return observe.snapshot(app.get_state(cfg))


@case("snapshot: bulk_update_state applies supersteps", "snapshots")
def bulk_update(engine):
    app = _linear(engine)
    cfg = _cfg("snap-bulk")
    app.invoke({"value": 0}, cfg)
    result = app.bulk_update_state(
        cfg, [[({"value": 1}, "a", None)], [({"value": 2}, "b", None)]]
    )
    return {
        "configs": observe.value(result),
        "state": observe.snapshot(app.get_state(cfg)),
    }


@case("snapshot: input_schema filters only the submitted input", "snapshots")
def input_schema_merge(engine):
    class State(TypedDict, total=False):
        a: int
        b: int

    class Input(TypedDict, total=False):
        a: int

    seen = []

    def node(state):
        seen.append(dict(state))
        return {"a": state["a"] + 1, "b": 10}

    graph = engine.StateGraph(State, input_schema=Input)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("snap-input-schema")
    app.invoke({"a": 1, "b": 99}, cfg)
    app.invoke({"a": 5}, cfg)
    return {
        "seen": observe.value(seen),
        "state": observe.value(app.get_state(cfg).values),
    }


@case("snapshot: subgraphs=True exposes nested task state", "snapshots")
def nested_task_state(engine):
    class State(TypedDict, total=False):
        value: int
        answer: object

    def ask(state):
        return {"answer": engine.interrupt({"question": "name"})}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("ask", ask)
    child_graph.add_edge(engine.START, "ask")
    child_graph.add_edge("ask", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("nested-task-state")
    app.invoke({"value": 1}, cfg)
    snapshot = app.get_state(cfg, subgraphs=True)
    tasks = []
    for task in snapshot.tasks:
        state = observe.snapshot(task.state) if task.state is not None else None
        tasks.append(
            {
                "name": task.name,
                "path": observe.value(task.path),
                "state": state,
            }
        )
    return tasks


@case("snapshot: a child namespace records its parent checkpoint", "snapshots")
def child_namespace_metadata(engine):
    class State(TypedDict, total=False):
        value: int

    def ask(state):
        return {"value": engine.interrupt("q")}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("ask", ask)
    child_graph.add_edge(engine.START, "ask")
    child_graph.add_edge("ask", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-namespace-metadata")
    app.invoke({"value": 1}, cfg)
    nested = app.get_state(cfg, subgraphs=True).tasks[0].state
    namespace = nested.config["configurable"]["checkpoint_ns"]
    direct = app.get_state(
        {"configurable": {"thread_id": cfg["configurable"]["thread_id"],
                          "checkpoint_ns": namespace}}
    )
    history = app.get_state_history(
        {"configurable": {"thread_id": cfg["configurable"]["thread_id"],
                          "checkpoint_ns": namespace}}
    )
    return {
        "nested": observe.value(nested.metadata),
        "direct": observe.value(direct.metadata),
        "history": [observe.value(item.metadata) for item in history],
    }


@case("snapshot: history combines before, limit and filter", "snapshots")
def history_combined_options(engine):
    graph = engine.StateGraph(SnapState)
    graph.add_node("n", lambda state: {"value": state["value"] + 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("history-combined")
    for _ in range(4):
        app.invoke({"value": 0}, cfg)
    rows = list(app.get_state_history(cfg))
    before = rows[2].config
    combined = app.get_state_history(
        cfg, before=before, limit=2, filter={"source": "loop"}
    )
    return {
        "all": observe.history(app, cfg),
        "combined": [observe.snapshot(item) for item in combined],
    }


@case("snapshot: history is a lazy iterator", "snapshots")
def history_iterator_type(engine):
    import types

    graph = engine.StateGraph(SnapState)
    graph.add_node("n", lambda state: {"value": state["value"] + 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("history-iterator")
    app.invoke({"value": 0}, cfg)
    history = app.get_state_history(cfg)
    is_generator = isinstance(history, types.GeneratorType)
    rows = len(list(history))

    async def consume():
        return [row async for row in app.aget_state_history(cfg)]

    return {
        "sync_generator": is_generator,
        "sync_rows": rows,
        "async_rows": len(asyncio.run(consume())),
    }


@case("snapshot: update_state addresses a child namespace", "snapshots")
def update_child_namespace(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    def inner(state):
        return {"value": state["value"] + 10}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("pause", pause)
    child_graph.add_node("inner", inner)
    child_graph.add_edge(engine.START, "pause")
    child_graph.add_edge("pause", "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-update")
    app.invoke({"value": 1}, cfg)
    namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config["configurable"][
        "checkpoint_ns"
    ]
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = app.update_state(target, {"value": 50}, as_node="pause")
    child_state = app.get_state(target)
    configurable = returned["configurable"]
    checkpoint_map = configurable.get("checkpoint_map") or {}
    return {
        "child_values": observe.value(child_state.values),
        "ns_matches": configurable.get("checkpoint_ns") == namespace,
        "map_keys": sorted(observe.shape(key) for key in checkpoint_map),
        "root_id_shape": observe.shape(checkpoint_map.get("")),
        "child_id_shape": observe.shape(checkpoint_map.get(namespace)),
    }


@case("snapshot: update_state at a child checkpoint", "snapshots")
def update_child_checkpoint(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("pause", pause)
    child_graph.add_edge(engine.START, "pause")
    child_graph.add_edge("pause", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-update-at")
    app.invoke({"value": 1}, cfg)
    namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config["configurable"][
        "checkpoint_ns"
    ]
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    checkpoint_id = app.get_state(child_cfg).config["configurable"]["checkpoint_id"]
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
            "checkpoint_id": checkpoint_id,
        }
    }
    returned = app.update_state(target, {"value": 60}, as_node="pause")
    configurable = returned["configurable"]
    return {
        "child_values": observe.value(app.get_state(child_cfg).values),
        "ns_matches": configurable.get("checkpoint_ns") == namespace,
        "new_checkpoint": configurable.get("checkpoint_id") != checkpoint_id,
        "map_keys": sorted(
            observe.shape(key) for key in configurable.get("checkpoint_map") or {}
        ),
    }


@case("snapshot: update_state by a child task id", "snapshots")
def update_child_task(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("pause", pause)
    child_graph.add_edge(engine.START, "pause")
    child_graph.add_edge("pause", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-update-task")
    app.invoke({"value": 1}, cfg)
    namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config["configurable"][
        "checkpoint_ns"
    ]
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    task_id = app.get_state(child_cfg).tasks[0].id
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = app.update_state(target, {"value": 60}, task_id=task_id)
    configurable = returned["configurable"]
    return {
        "child_values": observe.value(app.get_state(child_cfg).values),
        "ns_matches": configurable.get("checkpoint_ns") == namespace,
        "map_keys": sorted(
            observe.shape(key) for key in configurable.get("checkpoint_map") or {}
        ),
    }


@case("snapshot: bulk_update_state in a child namespace", "snapshots")
def bulk_update_child_namespace(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("pause", pause)
    child_graph.add_edge(engine.START, "pause")
    child_graph.add_edge("pause", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-bulk")
    app.invoke({"value": 1}, cfg)
    namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config["configurable"][
        "checkpoint_ns"
    ]
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = app.bulk_update_state(target, [[({"value": 60}, "pause", None)]])
    configurable = returned["configurable"]
    return {
        "child_values": observe.value(app.get_state(child_cfg).values),
        "ns_matches": configurable.get("checkpoint_ns") == namespace,
        "map_keys": sorted(
            observe.shape(key) for key in configurable.get("checkpoint_map") or {}
        ),
    }


@case("snapshot: child namespace history honours before and filter", "snapshots")
def child_history_options(engine):
    class State(TypedDict, total=False):
        value: int

    def inner(state):
        return {"value": state["value"] + 1}

    def pause(state):
        return {"value": engine.interrupt("q")}

    child_graph = engine.StateGraph(State)
    child_graph.add_node("pause", pause)
    child_graph.add_node("inner", inner)
    child_graph.add_edge(engine.START, "pause")
    child_graph.add_edge("pause", "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("child-history")
    app.invoke({"value": 1}, cfg)
    namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config["configurable"][
        "checkpoint_ns"
    ]
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    rows = list(app.get_state_history(child_cfg))
    filtered = list(
        app.get_state_history(child_cfg, limit=1, filter={"source": "loop"})
    )
    older = list(
        app.get_state_history(
            child_cfg, before=rows[0].config, limit=1, filter={"source": "input"}
        )
    )
    return {
        "all": [observe.snapshot(row) for row in rows],
        "filtered": [observe.snapshot(row) for row in filtered],
        "older": [observe.snapshot(row) for row in older],
    }


@case("snapshot: update_state at a nested child namespace", "snapshots")
def update_nested_child(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("pause", pause)
    grandchild_graph.add_edge(engine.START, "pause")
    grandchild_graph.add_edge("pause", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("grand", grandchild)
    child_graph.add_edge(engine.START, "grand")
    child_graph.add_edge("grand", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("nested-update")
    app.invoke({"value": 1}, cfg)
    child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": child_snapshot.config["configurable"]["checkpoint_ns"],
        }
    }
    grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
    namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = app.update_state(target, {"value": 99}, as_node="pause")
    checkpoint_map = returned["configurable"].get("checkpoint_map") or {}

    def clean(key):
        return "|".join(part.split(":", 1)[0] for part in key.split("|")) if key else ""

    return {
        "ns_parts": len(namespace.split("|")),
        "value": observe.value(app.get_state(target).values),
        "map_keys": sorted(clean(key) for key in checkpoint_map),
        "returned_ns": returned["configurable"].get("checkpoint_ns") == namespace,
    }


@case("snapshot: bulk_update_state at a nested child namespace", "snapshots")
def bulk_update_nested_child(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("pause", pause)
    grandchild_graph.add_edge(engine.START, "pause")
    grandchild_graph.add_edge("pause", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("grand", grandchild)
    child_graph.add_edge(engine.START, "grand")
    child_graph.add_edge("grand", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("nested-bulk")
    app.invoke({"value": 1}, cfg)
    child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": child_snapshot.config["configurable"]["checkpoint_ns"],
        }
    }
    grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
    namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = app.bulk_update_state(target, [[({"value": 99}, "pause", None)]])
    return {
        "value": observe.value(app.get_state(target).values),
        "map_keys": len(returned["configurable"].get("checkpoint_map") or {}),
        "returned_ns": returned["configurable"].get("checkpoint_ns") == namespace,
    }


@case("snapshot: update_state by a nested task id", "snapshots")
def update_nested_task(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("pause", pause)
    grandchild_graph.add_edge(engine.START, "pause")
    grandchild_graph.add_edge("pause", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("grand", grandchild)
    child_graph.add_edge(engine.START, "grand")
    child_graph.add_edge("grand", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("nested-task")
    app.invoke({"value": 1}, cfg)
    child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
    child_cfg = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": child_snapshot.config["configurable"]["checkpoint_ns"],
        }
    }
    grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
    namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    task_id = app.get_state(target).tasks[0].id
    returned = app.update_state(target, {"value": 99}, task_id=task_id)
    return {
        "value": observe.value(app.get_state(target).values),
        "map_keys": len(returned["configurable"].get("checkpoint_map") or {}),
        "returned_ns": returned["configurable"].get("checkpoint_ns") == namespace,
    }


@case("snapshot: update_state at a deeply nested namespace", "snapshots")
def update_deep_nested(engine):
    class State(TypedDict, total=False):
        value: int

    def pause(state):
        return {"value": engine.interrupt("q")}

    saved = engine.InMemorySaver()
    graph = engine.StateGraph(State)
    graph.add_node("pause", pause)
    graph.add_edge(engine.START, "pause")
    graph.add_edge("pause", engine.END)
    compiled = graph.compile()
    for level in range(3, 0, -1):
        wrapper = engine.StateGraph(State)
        wrapper.add_node(f"n{level}", compiled)
        wrapper.add_edge(engine.START, f"n{level}")
        wrapper.add_edge(f"n{level}", engine.END)
        compiled = wrapper.compile(checkpointer=saved if level == 1 else None)

    def deepest_namespace(cfg):
        snapshot = compiled.get_state(cfg, subgraphs=True)
        namespace = ""
        while snapshot.tasks and snapshot.tasks[0].state is not None:
            child = snapshot.tasks[0].state
            namespace = child.config["configurable"]["checkpoint_ns"]
            snapshot = compiled.get_state(
                {
                    "configurable": {
                        "thread_id": cfg["configurable"]["thread_id"],
                        "checkpoint_ns": namespace,
                    }
                },
                subgraphs=True,
            )
        return namespace

    cfg = _cfg("deep-update")
    compiled.invoke({"value": 1}, cfg)
    namespace = deepest_namespace(cfg)
    target = {
        "configurable": {
            "thread_id": cfg["configurable"]["thread_id"],
            "checkpoint_ns": namespace,
        }
    }
    returned = compiled.update_state(target, {"value": 99}, as_node="pause")

    cp_cfg = _cfg("deep-checkpoint")
    compiled.invoke({"value": 1}, cp_cfg)
    cp_namespace = deepest_namespace(cp_cfg)
    cp_target = {
        "configurable": {
            "thread_id": cp_cfg["configurable"]["thread_id"],
            "checkpoint_ns": cp_namespace,
        }
    }
    checkpoint_id = compiled.get_state(cp_target).config["configurable"][
        "checkpoint_id"
    ]
    addressed = {
        "configurable": {
            "thread_id": cp_cfg["configurable"]["thread_id"],
            "checkpoint_ns": cp_namespace,
            "checkpoint_id": checkpoint_id,
        }
    }
    cp_returned = compiled.update_state(addressed, {"value": 77}, as_node="pause")
    return {
        "depth": len(namespace.split("|")),
        "value": observe.value(compiled.get_state(target).values),
        "map_keys": len(returned["configurable"].get("checkpoint_map") or {}),
        "checkpoint_value": observe.value(
            compiled.get_state(cp_target).values
        ),
        "checkpoint_map_keys": len(
            cp_returned["configurable"].get("checkpoint_map") or {}
        ),
        "new_checkpoint": (
            cp_returned["configurable"].get("checkpoint_id") != checkpoint_id
        ),
    }


@case("snapshot: a closed SqliteSaver reports sqlite3.ProgrammingError", "snapshots")
def closed_sqlite_saver(engine):
    import os
    import tempfile

    class State(TypedDict, total=False):
        value: int

    path = os.path.join(tempfile.mkdtemp(), "closed.db")
    graph = engine.StateGraph(State)
    graph.add_node("n", lambda state: {"value": 1})
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    try:
        with engine.SqliteSaver.from_conn_string(path) as saver:
            app = graph.compile(checkpointer=saver)
        try:
            app.invoke({"value": 0}, _cfg("closed-sqlite"))
        except Exception as error:
            return {
                "type": type(error).__name__,
                "module": type(error).__module__,
                "message": str(error),
            }
        return None
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


@case("snapshot: a failed task keeps its error", "snapshots")
def failed_task(engine):
    def failing(state):
        raise ValueError("boom")

    graph = engine.StateGraph(SnapState)
    graph.add_node("bad", failing)
    graph.add_edge(engine.START, "bad")
    graph.add_edge("bad", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("snap-fail")
    error = None
    try:
        app.invoke({"value": 0}, cfg)
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    snapshot = observe.snapshot(app.get_state(cfg))
    return {"error": error, "state": snapshot}


@case("snapshot: parallel task order", "snapshots")
def parallel_task_order(engine):
    graph = engine.StateGraph(SnapState)
    graph.add_node("a", lambda state: {"value": 1})
    graph.add_node("b", lambda state: {"value": 2})
    graph.add_node("c", lambda state: {"value": 3})
    graph.add_edge(engine.START, "a")
    graph.add_edge(engine.START, "b")
    graph.add_edge("a", "c")
    graph.add_edge("b", "c")
    graph.add_edge("c", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())
    cfg = _cfg("snap-parallel")
    app.invoke({"value": 0}, cfg)
    return observe.history(app, cfg)


@case("snapshot: history addressed at one checkpoint", "snapshots")
def history_at_checkpoint(engine):
    app = _linear(engine)
    cfg = _cfg("snap-history-cid")
    app.invoke({"value": 0}, cfg)
    history = list(app.get_state_history(cfg))
    addressed = history[2].config
    return [observe.snapshot(s) for s in app.get_state_history(addressed)]


@case("snapshot: invoking an old checkpoint creates a fork row", "snapshots")
def fork_source(engine):
    app = _linear(engine)
    cfg = _cfg("snap-fork")
    app.invoke({"value": 0}, cfg)
    history = list(app.get_state_history(cfg))
    older = history[2].config
    app.update_state(older, {"value": 99}, as_node="a")
    return {
        "metadata": observe.value(app.get_state(cfg).metadata),
        "history": observe.history(app, cfg),
    }