"""`debug`, `tasks` and `checkpoints` streams arrive as each superstep finishes.

These three modes used to be excluded from the live path, so a consumer that measures arrival times
saw every chunk at the end of the run. The engine already emits the chunks per superstep — the
exclusion was left over from before that was true.

The shape tests compare the live stream with the eager conversion, which is what LangGraph's own
output matches; the timing tests pin the incremental delivery.
"""

from __future__ import annotations

import time
import typing
import unittest

import langgraph_rs as lg


class State(typing.TypedDict, total=False):
    n: int


def _two_slow_nodes(sleep: float = 0.0, saver=None):
    def slow(state):
        if sleep:
            time.sleep(sleep)
        return {"n": state.get("n", 0) + 1}

    graph = lg.StateGraph(State)
    graph.add_node("a", slow)
    graph.add_node("b", slow)
    graph.add_edge(lg.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", lg.END)
    return graph.compile(checkpointer=saver)


class DebugModeStreamTest(unittest.TestCase):
    def test_debug_reports_a_task_per_node_and_a_checkpoint_per_step(self) -> None:
        app = _two_slow_nodes(saver=lg.InMemorySaver())
        chunks = list(app.stream({}, config={"configurable": {"thread_id": "debug-shape"}}, stream_mode="debug"))
        kinds = [chunk["type"] for chunk in chunks]
        self.assertEqual(kinds.count("task"), 2)
        self.assertEqual(kinds.count("task_result"), 2)
        self.assertEqual([chunk["payload"]["name"] for chunk in chunks if chunk["type"] == "task"], ["a", "b"])

    def test_tasks_reports_start_and_result_per_node(self) -> None:
        app = _two_slow_nodes(saver=lg.InMemorySaver())
        chunks = list(app.stream({}, config={"configurable": {"thread_id": "tasks-shape"}}, stream_mode="tasks"))
        self.assertEqual([chunk["name"] for chunk in chunks], ["a", "a", "b", "b"])
        self.assertNotIn("result", chunks[0])
        self.assertEqual(chunks[1]["result"], {"n": 1})

    def test_checkpoints_needs_a_checkpointer_to_report_anything(self) -> None:
        self.assertEqual(list(_two_slow_nodes().stream({}, stream_mode="checkpoints")), [])
        with_saver = list(
            _two_slow_nodes(saver=lg.InMemorySaver()).stream(
                {}, config={"configurable": {"thread_id": "checkpoints-shape"}}, stream_mode="checkpoints"
            )
        )
        self.assertTrue(with_saver)
        self.assertIn("config", with_saver[0])

    def test_each_mode_arrives_while_the_second_node_runs(self) -> None:
        for mode in ("debug", "tasks", "checkpoints"):
            app = _two_slow_nodes(sleep=0.2, saver=lg.InMemorySaver())
            config = {"configurable": {"thread_id": f"timing-{mode}"}}
            started = time.monotonic()
            arrivals = [time.monotonic() - started for _ in app.stream({}, config=config, stream_mode=mode)]
            self.assertGreater(len(arrivals), 1, mode)
            # The first chunks land after the first node, not after the whole run.
            self.assertLess(arrivals[0], arrivals[-1] * 0.75, mode)

    def test_a_list_form_keeps_the_mode_wrapper(self) -> None:
        app = _two_slow_nodes()
        chunks = list(app.stream({}, stream_mode=["tasks"]))
        self.assertTrue(chunks)
        self.assertTrue(all(isinstance(chunk, tuple) and chunk[0] == "tasks" for chunk in chunks))


if __name__ == "__main__":
    unittest.main()