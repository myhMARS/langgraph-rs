"""LangGraph's root schema: ``StateGraph(dict)``.

A plain ``dict`` state is **one** channel (``__root__``) holding the whole state: a node's return
value replaces it, and two writers in one superstep raise ``InvalidUpdateError``. The extension
adapts its named-channel engine at the boundary, so these tests pin the observable behaviour.
"""

from __future__ import annotations

import unittest
import typing

import langgraph_rs as lg


def _one_node(fn: typing.Callable[[dict], typing.Any]) -> typing.Any:
    graph = lg.StateGraph(dict)
    graph.add_node("n", fn)
    graph.add_edge(lg.START, "n")
    graph.add_edge("n", lg.END)
    return graph.compile()


class RootSchemaTest(unittest.TestCase):
    def test_a_node_return_value_replaces_the_state(self) -> None:
        app = _one_node(lambda state: {"b": 2})
        self.assertEqual(app.invoke({"a": 0}), {"b": 2})

    def test_an_untouched_state_keeps_the_input(self) -> None:
        app = _one_node(lambda state: state)
        self.assertEqual(app.invoke({"a": 0}), {"a": 0})

    def test_parallel_writers_raise(self) -> None:
        graph = lg.StateGraph(dict)
        graph.add_node("x", lambda state: {"x": 1})
        graph.add_node("y", lambda state: {"y": 2})
        graph.add_edge(lg.START, "x")
        graph.add_edge(lg.START, "y")
        graph.add_edge("x", lg.END)
        graph.add_edge("y", lg.END)
        app = graph.compile()
        with self.assertRaises(Exception) as caught:
            app.invoke({"a": 0})
        self.assertIn("__root__", str(caught.exception))

    def test_nodes_see_the_previous_node_output(self) -> None:
        graph = lg.StateGraph(dict)
        graph.add_node("first", lambda state: {"count": state.get("count", 0) + 1})
        graph.add_node("second", lambda state: dict(state, doubled=state["count"] * 2))
        graph.add_edge(lg.START, "first")
        graph.add_edge("first", "second")
        graph.add_edge("second", lg.END)
        self.assertEqual(graph.compile().invoke({"count": 1}), {"count": 2, "doubled": 4})

    def test_snapshot_and_history_carry_the_plain_state(self) -> None:
        graph = lg.StateGraph(dict)
        graph.add_node("n", lambda state: {"v": state.get("v", 0) + 1})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "root"}}

        self.assertEqual(app.invoke({"v": 1}, config), {"v": 2})
        self.assertEqual(app.get_state(config).values, {"v": 2})
        self.assertEqual(
            [row.values for row in app.get_state_history(config)][:1], [{"v": 2}]
        )

    def test_streams_expose_the_plain_state(self) -> None:
        graph = lg.StateGraph(dict)
        graph.add_node("n", lambda state: {"v": state.get("v", 0) + 1})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "root-stream"}}

        updates = list(app.stream({"v": 1}, config, stream_mode="updates"))
        self.assertEqual(updates, [{"n": {"v": 2}}])
        values = list(app.stream({"v": 1}, config, stream_mode="values"))
        self.assertEqual(values[0], {"v": 1})
        self.assertEqual(values[-1], {"v": 2})

    def test_update_state_takes_the_plain_state(self) -> None:
        graph = lg.StateGraph(dict)
        graph.add_node("n", lambda state: state)
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "root-update"}}
        app.invoke({"v": 1}, config)

        app.update_state(config, {"v": 9}, as_node="n")
        self.assertEqual(app.get_state(config).values, {"v": 9})


if __name__ == "__main__":  # pragma: no cover
    unittest.main()