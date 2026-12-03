"""LangGraph materialises a reducer channel's default before the first write.

`BinaryOperatorAggregate` starts at the annotation's empty value, so `Annotated[list, operator.add]`
appears as `[]` in the final state (and in snapshots) even when no node writes to it. The extension
matches that; these tests pin it.
"""

from __future__ import annotations

import operator
import typing
import unittest

import langgraph_rs as lg


class DefaultsTest(unittest.TestCase):
    def test_annotated_reducers_materialise_their_empty_value(self) -> None:
        class State(typing.TypedDict, total=False):
            n: typing.Annotated[int, operator.add]
            m: typing.Annotated[int, operator.add]
            s: typing.Annotated[str, operator.add]
            d: typing.Annotated[dict, operator.add]
            items: typing.Annotated[list, operator.add]

        graph = lg.StateGraph(State)
        graph.add_node("write_n", lambda state: {"n": 5})
        graph.add_edge(lg.START, "write_n")
        graph.add_edge("write_n", lg.END)

        out = graph.compile().invoke({})
        self.assertEqual(out["n"], 5)
        self.assertEqual(out["m"], 0)
        self.assertEqual(out["s"], "")
        self.assertEqual(out["d"], {})
        self.assertEqual(out["items"], [])

    def test_a_written_channel_keeps_its_write(self) -> None:
        class State(typing.TypedDict, total=False):
            items: typing.Annotated[list, operator.add]

        graph = lg.StateGraph(State)
        graph.add_node("add", lambda state: {"items": ["b"]})
        graph.add_edge(lg.START, "add")
        graph.add_edge("add", lg.END)

        self.assertEqual(graph.compile().invoke({"items": ["a"]})["items"], ["a", "b"])

    def test_messages_channel_starts_empty(self) -> None:
        class State(typing.TypedDict, total=False):
            messages: typing.Annotated[list, "add_messages"]

        graph = lg.StateGraph(State)
        graph.add_node("noop", lambda state: {})
        graph.add_edge(lg.START, "noop")
        graph.add_edge("noop", lg.END)

        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "defaults"}}
        app.invoke({}, config)
        self.assertEqual(app.get_state(config).values["messages"], [])

    def test_defaults_are_visible_in_history(self) -> None:
        class State(typing.TypedDict, total=False):
            items: typing.Annotated[list, operator.add]

        graph = lg.StateGraph(State)
        graph.add_node("noop", lambda state: {})
        graph.add_edge(lg.START, "noop")
        graph.add_edge("noop", lg.END)

        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "history-defaults"}}
        app.invoke({}, config)
        for row in app.get_state_history(config):
            if row.values:
                self.assertIn("items", row.values)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()