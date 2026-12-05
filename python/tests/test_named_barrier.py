import unittest

from typing_extensions import Annotated, TypedDict

import langgraph_rs
from langgraph_rs.channels.named_barrier_value import (
    NamedBarrierValueAfterFinish,
)
from langgraph_rs.errors import EmptyChannelError


class NamedBarrierValueAfterFinishTest(unittest.TestCase):
    def test_channel_only_opens_after_finish(self) -> None:
        channel = NamedBarrierValueAfterFinish(str, {"a", "b"})
        channel.key = "joined"
        self.assertTrue(channel.update(["a"]))
        with self.assertRaises(EmptyChannelError):
            channel.get()
        self.assertTrue(channel.update(["b"]))
        # Every writer arrived, but `finish()` has not been called yet.
        with self.assertRaises(EmptyChannelError):
            channel.get()
        self.assertFalse(channel.is_available())
        self.assertTrue(channel.finish())
        self.assertIsNone(channel.get())
        self.assertTrue(channel.is_available())
        self.assertTrue(channel.consume())
        self.assertFalse(channel.finish())

    def test_graph_finishes_the_barrier_at_the_terminal_step(self) -> None:
        class State(TypedDict):
            joined: Annotated[
                None, NamedBarrierValueAfterFinish(str, {"a", "b"})
            ]
            x: int

        seen = []

        def a(state):
            return {"joined": "a", "x": 1}

        def b(state):
            return {"joined": "b"}

        def c(state):
            seen.append(dict(state))
            return {}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_node("c", c)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge(langgraph_rs.START, "b")
        graph.add_edge(["a", "b"], "c")
        graph.add_edge("c", langgraph_rs.END)

        saver = langgraph_rs.InMemorySaver()
        app = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "barrier"}}
        result = app.invoke({"x": 0}, config)

        # The joiner runs before the graph finishes, so the barrier is still unavailable.
        self.assertEqual(seen, [{"x": 1}])
        # The terminal checkpoint opens the complete barrier as `None`.
        self.assertEqual(app.get_state(config).values, {"joined": None, "x": 1})
        self.assertEqual(saver.get_tuple(config).checkpoint["channel_values"]["joined"], True)
        self.assertEqual(result["x"], 1)

    def test_deferred_join_uses_the_join_trigger(self) -> None:
        class State(TypedDict):
            x: int

        runs = []

        def a(state):
            return {"x": 1}

        def b(state):
            return {}

        def c(state):
            runs.append(dict(state))
            return {}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_node("c", c, defer=True)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("a", "c")
        graph.add_edge("b", "c")
        graph.add_edge("c", langgraph_rs.END)

        starts = [
            chunk
            for chunk in graph.compile().stream({"x": 0}, stream_mode="tasks")
            if chunk.get("name") == "c" and "input" in chunk
        ]
        self.assertEqual(len(runs), 1)
        self.assertEqual(starts[0]["triggers"], ("join:a+b:c",))

    def test_non_deferred_multi_source_runs_once(self) -> None:
        class State(TypedDict):
            x: int

        runs = []

        def a(state):
            return {"x": 1}

        def b(state):
            return {}

        def c(state):
            runs.append(dict(state))
            return {}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_node("c", c)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge(["a", "b"], "c")
        graph.add_edge("c", langgraph_rs.END)

        starts = [
            chunk
            for chunk in graph.compile().stream({"x": 0}, stream_mode="tasks")
            if chunk.get("name") == "c" and "input" in chunk
        ]
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs, [{"x": 1}])
        self.assertEqual(starts[0]["triggers"], ("join:a+b:c",))

    def test_join_state_survives_resume(self) -> None:
        class State(TypedDict):
            x: int

        runs = []

        def a(state):
            return {"x": 1}

        def b(state):
            return {}

        def c(state):
            runs.append(dict(state))
            return {}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_node("c", c)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge(["a", "b"], "c")
        graph.add_edge("c", langgraph_rs.END)

        saver = langgraph_rs.InMemorySaver()
        app = graph.compile(checkpointer=saver, interrupt_before=["b"])
        config = {"configurable": {"thread_id": "join-resume"}}
        app.invoke({"x": 0}, config)
        self.assertEqual(
            saver.get_tuple(config).checkpoint["channel_values"]["join:a+b:c"], ["a"]
        )
        self.assertEqual(app.get_state(config).values, {"x": 1})
        app.invoke(None, config)
        self.assertEqual(runs, [{"x": 1}])
