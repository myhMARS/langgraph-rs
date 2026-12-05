"""Asynchronous API parity: ainvoke, astream, abatch, interrupts and state APIs."""
from __future__ import annotations

import asyncio
from typing import Annotated, TypedDict

from audit import observe
from audit.harness import case


class AsyncState(TypedDict, total=False):
    value: int
    log: list


def _cfg(tag):
    return {"configurable": {"thread_id": tag}}


def _linear(engine, *, async_nodes=False):
    def node(state):
        return {"value": state["value"] + 1, "log": ["n"]}

    async def anode(state):
        await asyncio.sleep(0)
        return {"value": state["value"] + 1, "log": ["n"]}

    graph = engine.StateGraph(AsyncState)
    graph.add_node("n", anode if async_nodes else node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return graph.compile()


@case("async: ainvoke runs sync nodes", "async")
def async_invoke_sync_node(engine):
    return asyncio.run(_linear(engine).ainvoke({"value": 1, "log": []}))


@case("async: ainvoke runs async nodes", "async")
def async_invoke_async_node(engine):
    return asyncio.run(_linear(engine, async_nodes=True).ainvoke({"value": 1, "log": []}))


@case("async: astream yields v1 and v2 chunks", "async")
def async_stream(engine):
    async def scenario():
        app = _linear(engine, async_nodes=True)
        v1 = [
            chunk
            async for chunk in app.astream(
                {"value": 0, "log": []}, stream_mode=["values", "updates"]
            )
        ]
        v2 = [
            chunk
            async for chunk in app.astream(
                {"value": 0, "log": []}, stream_mode=["values", "updates"], version="v2"
            )
        ]
        return {"v1": observe.chunks(v1), "v2": observe.chunks(v2)}

    return asyncio.run(scenario())


@case("async: interrupt pauses and Command(resume) continues", "async")
def async_interrupt(engine):
    async def node(state):
        answer = engine.interrupt({"question": "name"})
        return {"value": len(str(answer))}

    graph = engine.StateGraph(AsyncState)
    graph.add_node("ask", node)
    graph.add_edge(engine.START, "ask")
    graph.add_edge("ask", engine.END)
    app = graph.compile(checkpointer=engine.InMemorySaver())

    async def scenario():
        cfg = _cfg("async-interrupt")
        first = await app.ainvoke({"value": 0}, cfg)
        second = await app.ainvoke(engine.Command(resume="Ada"), cfg)
        state = await app.aget_state(cfg)
        return {
            "paused": observe.value(first),
            "resumed": observe.value(second),
            "state": observe.value(getattr(state, "values", state)),
        }

    return asyncio.run(scenario())


@case("async: pydantic context schema coerces the mapping", "async")
def async_pydantic_context(engine):
    from pydantic import BaseModel

    class Context(BaseModel):
        user: str

    async def node(state, runtime):
        return {"value": runtime.context.user}

    graph = engine.StateGraph(AsyncState, context_schema=Context)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    return observe.value(
        asyncio.run(
            graph.compile().ainvoke({"value": "", "log": []}, context={"user": "ada"})
        )
    )


@case("async: context flows into an async subgraph", "async")
def async_context_subgraph(engine):
    class State(TypedDict, total=False):
        value: str

    class Context(TypedDict, total=False):
        user: str

    async def child_node(state, runtime):
        return {"value": runtime.context["user"]}

    child_graph = engine.StateGraph(State, context_schema=Context)
    child_graph.add_node("inner", child_node)
    child_graph.add_edge(engine.START, "inner")
    child_graph.add_edge("inner", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State, context_schema=Context)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    return observe.value(
        asyncio.run(parent.compile().ainvoke({"value": ""}, context={"user": "ada"}))
    )


@case("async: update_state at a child namespace", "async")
def async_child_update(engine):
    async def scenario():
        def pause(state):
            return {"value": engine.interrupt("q")}

        child_graph = engine.StateGraph(AsyncState)
        child_graph.add_node("pause", pause)
        child_graph.add_edge(engine.START, "pause")
        child_graph.add_edge("pause", engine.END)
        child = child_graph.compile()

        parent = engine.StateGraph(AsyncState)
        parent.add_node("child", child)
        parent.add_edge(engine.START, "child")
        parent.add_edge("child", engine.END)
        app = parent.compile(checkpointer=engine.InMemorySaver())
        cfg = _cfg("async-child-update")
        await app.ainvoke({"value": 1, "log": []}, cfg)
        namespace = (await app.aget_state(cfg, subgraphs=True)).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        target = {
            "configurable": {
                "thread_id": cfg["configurable"]["thread_id"],
                "checkpoint_ns": namespace,
            }
        }
        returned = await app.aupdate_state(target, {"value": 60}, as_node="pause")
        child_state = await app.aget_state(target)
        return {
            "child": observe.value(child_state.values),
            "ns_matches": returned["configurable"].get("checkpoint_ns")
            == namespace,
            "map_keys": sorted(
                observe.shape(key)
                for key in returned["configurable"].get("checkpoint_map") or {}
            ),
        }

    return asyncio.run(scenario())


@case("async: child history filter and paging", "async")
def async_child_history(engine):
    async def scenario():
        def pause(state):
            return {"value": engine.interrupt("q")}

        child_graph = engine.StateGraph(AsyncState)
        child_graph.add_node("pause", pause)
        child_graph.add_edge(engine.START, "pause")
        child_graph.add_edge("pause", engine.END)
        child = child_graph.compile()

        parent = engine.StateGraph(AsyncState)
        parent.add_node("child", child)
        parent.add_edge(engine.START, "child")
        parent.add_edge("child", engine.END)
        app = parent.compile(checkpointer=engine.InMemorySaver())
        cfg = _cfg("async-child-history")
        await app.ainvoke({"value": 1, "log": []}, cfg)
        namespace = (await app.aget_state(cfg, subgraphs=True)).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        child_cfg = {
            "configurable": {
                "thread_id": cfg["configurable"]["thread_id"],
                "checkpoint_ns": namespace,
            }
        }
        rows = [row async for row in app.aget_state_history(child_cfg)]
        filtered = [
            row
            async for row in app.aget_state_history(
                child_cfg, limit=1, filter={"source": "loop"}
            )
        ]
        older = [
            row
            async for row in app.aget_state_history(
                child_cfg,
                before=rows[0].config,
                limit=1,
                filter={"source": "input"},
            )
        ]
        return {
            "sources": [row.metadata["source"] for row in rows],
            "filtered": [row.metadata["source"] for row in filtered],
            "older": [row.metadata["source"] for row in older],
        }

    return asyncio.run(scenario())


@case("async: aget_subgraphs mirrors namespace and recurse", "async")
def async_subgraph_options(engine):
    async def scenario():
        grandchild_graph = engine.StateGraph(AsyncState)
        grandchild_graph.add_node("inner", lambda state: {})
        grandchild_graph.add_edge(engine.START, "inner")
        grandchild_graph.add_edge("inner", engine.END)
        grandchild = grandchild_graph.compile()

        child_graph = engine.StateGraph(AsyncState)
        child_graph.add_node("sub", grandchild)
        child_graph.add_edge(engine.START, "sub")
        child_graph.add_edge("sub", engine.END)
        child = child_graph.compile()

        parent = engine.StateGraph(AsyncState)
        parent.add_node("child", child)
        parent.add_edge(engine.START, "child")
        parent.add_edge("child", engine.END)
        app = parent.compile()

        result = {}
        for option in (
            {},
            {"recurse": True},
            {"namespace": "child", "recurse": True},
            {"namespace": "child|sub", "recurse": True},
        ):
            names = [
                name
                async for name, _ in app.aget_subgraphs(**option)
            ]
            result[str(option)] = names
        return result

    return asyncio.run(scenario())


@case("async: astream messages mode forwards a node message", "async")
def async_stream_messages(engine):
    from langchain_core.messages import AIMessage

    class State(TypedDict, total=False):
        messages: list

    State.__annotations__["messages"] = Annotated[list, engine.add_messages]

    async def node(state):
        return {"messages": [AIMessage(content="hi")]}

    graph = engine.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(engine.START, "n")
    graph.add_edge("n", engine.END)
    app = graph.compile()

    async def scenario():
        chunks = []
        async for message, metadata in app.astream(
            {"messages": []}, stream_mode="messages"
        ):
            cleaned = {
                key: list(value) if isinstance(value, tuple) else value
                for key, value in metadata.items()
            }
            namespace = cleaned.get("langgraph_checkpoint_ns")
            if isinstance(namespace, str):
                cleaned["langgraph_checkpoint_ns"] = namespace.split(":", 1)[0]
            chunks.append(
                {
                    "type": type(message).__name__,
                    "content": message.content,
                    "metadata": cleaned,
                }
            )
        return chunks

    return asyncio.run(scenario())


@case("async: astream messages metadata inside a subgraph", "async")
def async_stream_messages_subgraph(engine):
    from langchain_core.messages import AIMessage

    class State(TypedDict, total=False):
        messages: list

    State.__annotations__["messages"] = Annotated[list, engine.add_messages]

    def node(state):
        return {"messages": [AIMessage(content="hi")]}

    grandchild_graph = engine.StateGraph(State)
    grandchild_graph.add_node("deep", node)
    grandchild_graph.add_edge(engine.START, "deep")
    grandchild_graph.add_edge("deep", engine.END)
    grandchild = grandchild_graph.compile()

    child_graph = engine.StateGraph(State)
    child_graph.add_node("sub", grandchild)
    child_graph.add_edge(engine.START, "sub")
    child_graph.add_edge("sub", engine.END)
    child = child_graph.compile()

    parent = engine.StateGraph(State)
    parent.add_node("child", child)
    parent.add_edge(engine.START, "child")
    parent.add_edge("child", engine.END)
    app = parent.compile()

    def clean_namespace(value):
        return "|".join(part.split(":", 1)[0] for part in value.split("|"))

    async def scenario():
        chunks = []
        async for namespace, (message, metadata) in app.astream(
            {"messages": []}, stream_mode="messages", subgraphs=True
        ):
            cleaned = {
                key: clean_namespace(value)
                if key in ("langgraph_checkpoint_ns", "checkpoint_ns")
                else list(value)
                if isinstance(value, tuple)
                else value
                for key, value in metadata.items()
            }
            chunks.append(
                {
                    "namespace": [part.split(":", 1)[0] for part in namespace],
                    "content": message.content,
                    "metadata": cleaned,
                }
            )
        return chunks

    return asyncio.run(scenario())


@case("async: abatch returns one result per input", "async")
def async_batch(engine):
    async def scenario():
        app = _linear(engine, async_nodes=True)
        return await app.abatch([{"value": 1, "log": []}, {"value": 5, "log": []}])

    return observe.value(asyncio.run(scenario()))


@case("async: aget_state and aupdate_state", "async")
def async_state_api(engine):
    async def scenario():
        app = _linear(engine, async_nodes=True)
        cfg = _cfg("async-state")
        await app.ainvoke({"value": 1, "log": []}, cfg)
        before = await app.aget_state(cfg)
        await app.aupdate_state(cfg, {"value": 10}, as_node="n")
        after = await app.aget_state(cfg)
        return {
            "before": observe.snapshot(before),
            "after": observe.snapshot(after),
        }

    return asyncio.run(scenario())