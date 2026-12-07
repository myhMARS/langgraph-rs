"""The async builder exposes the same schema layers as the sync one.

LagGraph's channel views (`input_schema`, `output_schema`, `private_schema`) and the managed values
filter inside the engine's state schema, which the async builder shares; these tests pin that the
`AsyncStateGraph` keywords reach it instead of being accepted and dropped.
"""

from __future__ import annotations

import asyncio
import typing
import unittest

import langgraph_rs as lg


class Full(typing.TypedDict, total=False):
    a: int
    b: int
    plan: str


def _build(sync: bool):
    if sync:
        graph = lg.StateGraph(Full, input_schema=["a"], output_schema=["b"], private_schema=["plan"])
        graph.add_node("n", lambda state: {"b": state.get("b", 0) + 1, "plan": "internal"})
    else:

        async def node(state):
            return {"b": state.get("b", 0) + 1, "plan": "internal"}

        graph = lg.AsyncStateGraph(
            Full, input_schema=["a"], output_schema=["b"], private_schema=["plan"]
        )
        graph.add_node("n", node)
    graph.add_edge(lg.START, "n")
    graph.add_edge("n", lg.END)
    return graph.compile()


class AsyncChannelLayerTest(unittest.TestCase):
    def test_the_async_builder_applies_input_and_output_schemas(self) -> None:
        # `b` is not an input channel, so the caller's 5 never reaches the node; `a` never reaches
        # the caller because it is not an output channel.
        self.assertEqual(asyncio.run(_build(False).ainvoke({"a": 1, "b": 5})), {"b": 1})

    def test_both_builders_agree(self) -> None:
        payload = {"a": 1, "b": 5, "plan": "from-caller"}
        self.assertEqual(_build(True).invoke(dict(payload)), {"b": 1})
        self.assertEqual(asyncio.run(_build(False).ainvoke(dict(payload))), {"b": 1})

    def test_a_private_channel_is_never_returned(self) -> None:
        result = asyncio.run(_build(False).ainvoke({"a": 1}))
        self.assertNotIn("plan", result)

    def test_managed_values_reach_async_nodes(self) -> None:
        class Managed(typing.TypedDict, total=False):
            seen: list

        async def peek(state):
            return {"seen": [state.get("remaining_steps"), state.get("is_last_step")]}

        graph = lg.AsyncStateGraph(Managed, managed_values=True)
        graph.add_node("peek", peek)
        graph.add_edge(lg.START, "peek")
        graph.add_edge("peek", lg.END)

        seen = asyncio.run(graph.compile().ainvoke({}))["seen"]
        self.assertIsInstance(seen[0], int)
        self.assertFalse(seen[1])

    def test_schema_classes_work_as_well_as_name_lists(self) -> None:
        class InSchema(typing.TypedDict, total=False):
            a: int

        class OutSchema(typing.TypedDict, total=False):
            b: int

        async def node(state):
            return {"b": state.get("b", 0) + 1}

        graph = lg.AsyncStateGraph(Full, input_schema=InSchema, output_schema=OutSchema)
        graph.add_node("n", node)
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)

        self.assertEqual(asyncio.run(graph.compile().ainvoke({"a": 1, "b": 5})), {"b": 1})


if __name__ == "__main__":
    unittest.main()