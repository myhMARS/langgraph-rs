"""A `Command` input streams live.

The live path used to require a plain input state, so every resume went through the eager path and
its chunks arrived at the end of the run. The resume is now extracted on the Python side of the
bridge and the worker calls the thread variant, so a resumed run yields each superstep as it
finishes, and `stream(None, config)` continues a thread the same way.
"""

from __future__ import annotations

import time
import typing
import unittest

import langgraph_rs as lg


class State(typing.TypedDict, total=False):
    step: int


def _pausing_graph():
    from langgraph_rs.config import get_stream_writer

    def ask(state):
        get_stream_writer()({"note": "asking"})
        return {"step": lg.interrupt({"q": "ok"})}

    def slow_after(state):
        get_stream_writer()({"note": "working"})
        time.sleep(0.2)
        return {"step": state["step"] + 1}

    def slow_again(state):
        time.sleep(0.2)
        return {"step": state["step"] + 1}

    graph = lg.StateGraph(State)
    graph.add_node("ask", ask)
    graph.add_node("after", slow_after)
    graph.add_node("again", slow_again)
    graph.add_edge(lg.START, "ask")
    graph.add_edge("ask", "after")
    graph.add_edge("after", "again")
    graph.add_edge("again", lg.END)
    return graph.compile(checkpointer=lg.InMemorySaver())


class LiveCommandTest(unittest.TestCase):
    def test_a_resumed_run_streams_each_superstep(self) -> None:
        app = _pausing_graph()
        config = {"configurable": {"thread_id": "live-command-1"}}
        list(app.stream({"step": 0}, config=config, stream_mode="updates"))

        started = time.monotonic()
        arrivals = [
            (time.monotonic() - started, chunk)
            for chunk in app.stream(lg.Command(resume=7), config=config, stream_mode="updates")
        ]
        self.assertEqual([chunk for _, chunk in arrivals], [
            {"ask": {"step": 7}},
            {"after": {"step": 8}},
            {"again": {"step": 9}},
        ])
        # The resumed node's write arrives with its superstep, not at the end of the run.
        self.assertLess(arrivals[1][0], arrivals[-1][0] * 0.75)

    def test_node_writes_arrive_while_a_resumed_node_runs(self) -> None:
        app = _pausing_graph()
        config = {"configurable": {"thread_id": "live-command-2"}}
        list(app.stream({"step": 0}, config=config, stream_mode="updates"))

        started = time.monotonic()
        stamps = []
        for chunk in app.stream(lg.Command(resume=1), config=config, stream_mode="custom"):
            stamps.append((time.monotonic() - started, chunk))
        self.assertEqual([chunk for _, chunk in stamps], [{"note": "asking"}, {"note": "working"}])
        self.assertLess(stamps[-1][0], 0.4)

    def test_streaming_none_continues_the_thread_live(self) -> None:
        graph = lg.StateGraph(State)
        graph.add_node("one", lambda state: {"step": 1})
        graph.add_node("two", lambda state: {"step": state["step"] + 1})
        graph.add_edge(lg.START, "one")
        graph.add_edge("one", "two")
        graph.add_edge("two", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver(), interrupt_after=["one"])
        config = {"configurable": {"thread_id": "live-command-3"}}

        first = list(app.stream({"step": 0}, config=config, stream_mode="updates"))
        # A paused `updates` payload carries the interrupt marker, as LangGraph's does.
        self.assertEqual(first, [{"one": {"step": 1}, "__interrupt__": ()}])
        resumed = list(app.stream(None, config=config, stream_mode="updates"))
        self.assertEqual(resumed, [{"two": {"step": 2}}])

    def test_a_resume_without_a_thread_is_rejected(self) -> None:
        app = _pausing_graph()
        with self.assertRaises(ValueError):
            list(app.stream(lg.Command(resume=1), stream_mode="updates"))

    def test_a_resume_without_a_checkpointer_is_rejected(self) -> None:
        graph = lg.StateGraph(State)
        graph.add_node("n", lambda state: {"step": 1})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        with self.assertRaises(Exception):
            list(graph.compile().stream(lg.Command(resume=1), stream_mode="updates"))


if __name__ == "__main__":
    unittest.main()