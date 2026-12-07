"""A one-element `stream_mode` list streams live, and keeps LangGraph's `(mode, payload)` shape.

The live path used to be limited to a bare mode string because the list form has to wrap each chunk;
once the wrapper is applied as the chunk arrives, `stream_mode=["updates"]` is as incremental as
`stream_mode="updates"`. The shapes here are the ones LangGraph 1.2.25 prints for the same graphs.
"""

from __future__ import annotations

import time
import typing
import unittest

import langgraph_rs as lg


class State(typing.TypedDict, total=False):
    n: int


def _build(sleep: float = 0.0, write: bool = False):
    from langgraph_rs.config import get_stream_writer

    def step(state):
        if write:
            get_stream_writer()({"note": "mid"})
        if sleep:
            time.sleep(sleep)
        return {"n": 1}

    graph = lg.StateGraph(State)
    graph.add_node("a", step)
    graph.add_node("b", step)
    graph.add_edge(lg.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", lg.END)
    return graph.compile()


class SingleModeListTest(unittest.TestCase):
    def test_a_one_element_list_wraps_each_chunk(self) -> None:
        self.assertEqual(
            list(_build().stream({}, stream_mode=["updates"])),
            [("updates", {"a": {"n": 1}}), ("updates", {"b": {"n": 1}})],
        )

    def test_values_and_custom_keep_their_wrapper(self) -> None:
        self.assertEqual(
            list(_build().stream({}, stream_mode=["values"])),
            [("values", {"n": 1}), ("values", {"n": 1})],
        )
        self.assertEqual(
            list(_build(write=True).stream({}, stream_mode=["custom"])),
            [("custom", {"note": "mid"}), ("custom", {"note": "mid"})],
        )

    def test_a_one_element_list_arrives_as_each_superstep_finishes(self) -> None:
        app = _build(sleep=0.2)
        started = time.monotonic()
        arrivals = [(time.monotonic() - started, chunk) for chunk in app.stream({}, stream_mode=["updates"])]
        self.assertEqual(len(arrivals), 2)
        # Relative, not absolute: the first superstep lands well before the run finishes, which is
        # the property under test and does not flake on a loaded machine.
        self.assertLess(arrivals[0][0], arrivals[1][0] * 0.75)

    def test_a_bare_string_is_unchanged(self) -> None:
        self.assertEqual(
            list(_build().stream({}, stream_mode="updates")),
            [{"a": {"n": 1}}, {"b": {"n": 1}}],
        )

    def test_multi_mode_lists_still_pair_every_chunk(self) -> None:
        self.assertEqual(
            list(_build().stream({}, stream_mode=["updates", "values"])),
            [
                ("updates", {"a": {"n": 1}}),
                ("values", {"n": 1}),
                ("updates", {"b": {"n": 1}}),
                ("values", {"n": 1}),
            ],
        )

    def test_the_returned_stream_replays(self) -> None:
        stream = _build().stream({}, stream_mode=["updates"])
        self.assertEqual(list(stream), list(stream))

    def test_subgraph_streams_keep_their_own_shape(self) -> None:
        # `subgraphs=True` already wraps chunks with namespaces, so the list form stays eager.
        inner = lg.StateGraph(State)
        inner.add_node("step", lambda state: {"n": 1})
        inner.add_edge(lg.START, "step")
        inner.add_edge("step", lg.END)

        outer = lg.StateGraph(State)
        outer.add_node("child", inner.compile())
        outer.add_edge(lg.START, "child")
        outer.add_edge("child", lg.END)

        chunks = list(outer.compile().stream({}, stream_mode=["updates"], subgraphs=True))
        self.assertTrue(chunks)
        self.assertTrue(all(isinstance(chunk, tuple) for chunk in chunks))


if __name__ == "__main__":
    unittest.main()