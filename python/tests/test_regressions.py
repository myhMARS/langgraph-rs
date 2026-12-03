"""Guards for regressions found by independent audits."""

import operator as op
import unittest
from typing import Annotated, TypedDict

import langgraph_rs


class RegressionGuardTest(unittest.TestCase):
    def test_reducer_over_a_non_json_value(self):
        """A `set` reducer folds from the first write, not from a fabricated empty mapping."""

        class TagState(TypedDict, total=False):
            tag_set: Annotated[set, op.or_]

        def build():
            graph = langgraph_rs.StateGraph(TagState)
            graph.add_node("n", lambda state: {"tag_set": {"c"}})
            graph.add_edge(langgraph_rs.START, "n")
            graph.add_edge("n", langgraph_rs.END)
            return graph.compile()

        self.assertEqual(sorted(build().invoke({})["tag_set"]), ["c"])
        self.assertEqual(
            sorted(build().invoke({"tag_set": {"a", "b"}})["tag_set"]), ["a", "b", "c"]
        )

    def test_get_store_inside_a_run_without_a_store_returns_none(self):
        from langgraph_rs.config import get_store

        seen = {}

        def node(state):
            seen["store"] = get_store()
            return {}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        graph.compile().invoke({"value": 0})
        self.assertIsNone(seen["store"])


if __name__ == "__main__":
    unittest.main()


class CooperativeStopTest(unittest.TestCase):
    """Walking away from a stream, or requesting a drain, stops the run at a boundary."""

    @staticmethod
    def _app(slow_nodes=(), delay=0.6):
        """n1 -> n2 -> n3, with `slow_nodes` sleeping so the run cannot finish instantly."""
        import time

        ran = []

        def make(name):
            def node(state):
                ran.append(name)
                if name in slow_nodes:
                    time.sleep(delay)
                return {"value": int(name[1:])}

            return node

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        for name in ("n1", "n2", "n3"):
            graph.add_node(name, make(name))
        graph.add_edge(langgraph_rs.START, "n1")
        graph.add_edge("n1", "n2")
        graph.add_edge("n2", "n3")
        graph.add_edge("n3", langgraph_rs.END)
        return graph.compile(checkpointer=langgraph_rs.InMemorySaver()), ran

    def test_closing_a_stream_stops_the_run(self):
        import time

        # Take one chunk (n1 is slow, so the run is mid-flight) and then walk away.
        app, ran = self._app(slow_nodes=("n1", "n2"))
        config = {"configurable": {"thread_id": "coop-stream"}}
        stream = app.stream({"value": 0}, config, stream_mode="updates")
        next(iter(stream))
        stream.close()
        time.sleep(2.0)
        self.assertIn("n1", ran)
        self.assertNotIn("n3", ran)
        snapshot = app.get_state(config)
        # The drain lands before whichever node was running: n2 may or may not have started.
        self.assertIn(snapshot["next"], [("n2",), ("n3",)])

    def test_request_drain_stops_at_a_superstep_boundary(self):
        import threading
        import time

        app, ran = self._app(slow_nodes=("n1", "n2"))
        config = {"configurable": {"thread_id": "coop-drain"}}
        control = langgraph_rs.RunControl()
        result = {}

        def run():
            try:
                app.invoke({"value": 0}, config, control=control)
                result["outcome"] = "completed"
            except BaseException as exc:  # noqa: BLE001 - reported to the assertion below
                result["outcome"] = type(exc).__name__

        thread = threading.Thread(target=run)
        thread.start()
        time.sleep(0.1)  # let n1 start, so the drain lands mid-run
        control.request_drain("user stop")
        thread.join(timeout=10)
        self.assertEqual(result["outcome"], "GraphDrained")
        snapshot = app.get_state(config)
        self.assertIn("n1", ran)
        self.assertEqual(snapshot["next"], ("n2",))

class PreRunDrainTest(unittest.TestCase):
    """A drain requested before the first superstep still stores LangGraph's input checkpoint."""

    @staticmethod
    def _app():
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n1", lambda state: {"value": 1})
        graph.add_node("n2", lambda state: {"value": 2})
        graph.add_edge(langgraph_rs.START, "n1")
        graph.add_edge("n1", "n2")
        graph.add_edge("n2", langgraph_rs.END)
        return graph.compile(checkpointer=langgraph_rs.InMemorySaver())

    def test_input_checkpoint_is_written_and_resumable(self):
        from langgraph_rs.errors import GraphDrained

        app = self._app()
        config = {"configurable": {"thread_id": "pre-drain"}}
        control = langgraph_rs.RunControl()
        control.request_drain("pre")
        with self.assertRaises(GraphDrained) as raised:
            app.invoke({"value": 0}, config, control=control)
        self.assertEqual(str(raised.exception), "Graph drained: pre")
        self.assertEqual(raised.exception.reason, "pre")
        snapshot = app.get_state(config)
        self.assertEqual(snapshot["next"], ("__start__",))
        rows = list(app.get_state_history(config))
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0].metadata or {}).get("source"), "input")
        # The submitted input survived, so the thread can still run.
        self.assertEqual(app.invoke(None, config), {"value": 2})

    def test_stream_reports_graph_drained(self):
        from langgraph_rs.errors import GraphDrained

        app = self._app()
        config = {"configurable": {"thread_id": "pre-drain-stream"}}
        control = langgraph_rs.RunControl()
        control.request_drain("pre")
        with self.assertRaises(GraphDrained) as raised:
            list(app.stream({"value": 0}, config, stream_mode="updates", control=control))
        self.assertEqual(raised.exception.reason, "pre")
        self.assertEqual(app.get_state(config)["next"], ("__start__",))

class FunctionalEntrypointTest(unittest.TestCase):
    """`entrypoint` must report interrupts like LangGraph and expose `get_state`."""

    def _workflow(self):
        from langgraph_rs.func import entrypoint

        @entrypoint(checkpointer=langgraph_rs.InMemorySaver())
        def approval(value):
            answer = langgraph_rs.interrupt("approve?")
            return f"{value}:{answer}"

        return approval

    def test_paused_payload_holds_only_the_interrupts(self) -> None:
        workflow = self._workflow()
        config = {"configurable": {"thread_id": "fn-pause"}}

        paused = workflow.invoke("x", config)
        self.assertEqual(sorted(paused), ["__interrupt__"])
        self.assertEqual(paused["__interrupt__"][0].value, "approve?")
        self.assertIsInstance(workflow.invoke(langgraph_rs.Command(resume="yes"), config), str)

    def test_get_state_returns_the_plain_value(self) -> None:
        workflow = self._workflow()
        config = {"configurable": {"thread_id": "fn-state"}}
        workflow.invoke("x", config)
        workflow.invoke(langgraph_rs.Command(resume="yes"), config)

        self.assertEqual(workflow.get_state(config).values, "x:yes")
