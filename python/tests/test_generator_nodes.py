"""Generator nodes: the writes they yield are folded the way LangGraph folds them.

LangGraph wraps a node in `RunnableLambda`, whose `_invoke` drains a generator function and folds
the yielded chunks with `_ChunkAccumulator`: a chunk that supports `+` is added to the running
value, and a chunk that does not replaces it. For a node that yields dicts that means the last
mapping is the node's output; a chunk that is not a mapping at all ends up as the output and is
then rejected by the update parser, with the same message LangGraph prints.
"""

from __future__ import annotations

import asyncio
import operator
import typing
import unittest

import langgraph_rs as lg


class GeneratorNodeTest(unittest.TestCase):
    def test_the_last_mapping_a_generator_yields_is_the_output(self) -> None:
        def node(state):
            yield {"log": ["one"]}
            yield {"log": ["two"], "last": 2}

        graph = lg.StateGraph({"log": lambda left, right: left + right, "last": "last_value"})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        self.assertEqual(graph.compile().invoke({"log": []}), {"log": ["two"], "last": 2})

    def test_a_yield_wins_over_the_generators_return_value(self) -> None:
        def node(state):
            yield {"last": 9}
            return {"last": 42}  # reaching this requires the generator to be drained

        graph = lg.StateGraph({"last": "last_value"})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        self.assertEqual(graph.compile().invoke({}), {"last": 9})

    def test_non_mapping_yields_are_folded_then_rejected(self) -> None:
        def node(state):
            yield "progress 1"
            yield "progress 2"

        graph = lg.StateGraph({"last": "last_value"})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        with self.assertRaises(Exception) as caught:
            graph.compile().invoke({})
        self.assertIn("Expected dict, got progress 1progress 2", str(caught.exception))

    def test_an_async_generator_runs_under_ainvoke(self) -> None:
        async def node(state):
            yield {"log": ["one"]}
            yield {"log": ["two"], "last": 2}

        graph = lg.AsyncStateGraph({"log": lambda left, right: left + right, "last": "last_value"})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        result = asyncio.run(graph.compile().ainvoke({"log": []}))
        self.assertEqual(result, {"log": ["two"], "last": 2})

    def test_an_async_generator_also_runs_on_the_sync_builder(self) -> None:
        async def node(state):
            yield {"log": ["one"]}
            yield {"last": 2}

        graph = lg.StateGraph({"log": lambda left, right: left + right, "last": "last_value"})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        # dict + dict does not add, so the last mapping replaces the previous one.
        self.assertEqual(asyncio.run(graph.compile().ainvoke({})), {"last": 2})

    def test_streaming_reports_only_the_folded_state(self) -> None:
        def node(state):
            yield {"log": ["one"]}
            yield {"log": ["two"]}

        graph = lg.StateGraph({"log": lambda left, right: left + right})
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)
        app = graph.compile()

        values = list(app.stream({"log": []}, stream_mode="values"))
        updates = list(app.stream({"log": []}, stream_mode="updates"))
        self.assertEqual(values, [{"log": []}, {"log": ["two"]}])
        self.assertEqual(updates, [{"gen": {"log": ["two"]}}])

    def test_a_typed_state_schema_works_the_same_way(self) -> None:
        class State(typing.TypedDict, total=False):
            total: typing.Annotated[int, operator.add]

        def node(state):
            yield {"total": 1}
            yield {"total": 2}

        graph = lg.StateGraph(State)
        graph.add_node("gen", node)
        graph.add_edge(lg.START, "gen")
        graph.add_edge("gen", lg.END)

        self.assertEqual(graph.compile().invoke({}), {"total": 2})

    def test_ordinary_functions_are_left_alone(self) -> None:
        from langgraph_rs.graph._generator import drive_generator

        def node(state):
            return {"last": 1}

        self.assertIs(drive_generator(node), node)
        self.assertIsNone(drive_generator(None))


if __name__ == "__main__":
    unittest.main()