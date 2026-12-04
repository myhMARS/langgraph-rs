"""Guards for regressions found by independent audits."""

import operator as op
import asyncio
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

class ToolsStreamTest(unittest.TestCase):
    """`stream_mode="tools"` reports the ToolMessage, like LangGraph 1.2.25."""

    def _run(self):
        from langgraph_rs.graph.message import add_messages
        from langgraph_rs.prebuilt import ToolNode
        from langchain_core.messages import AIMessage, ToolMessage

        def add(a: int, b: int) -> int:
            """Add two numbers."""
            return a + b

        graph = langgraph_rs.StateGraph({"messages": add_messages})
        graph.add_node("tools", ToolNode([add]))
        graph.add_edge(langgraph_rs.START, "tools")
        graph.add_edge("tools", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        config = {"configurable": {"thread_id": "tools-stream"}}
        call = AIMessage(
            content="", tool_calls=[{"name": "add", "args": {"a": 1, "b": 2}, "id": "c1"}]
        )
        events = list(app.stream({"messages": [call]}, config, stream_mode="tools"))
        state = app.get_state(config).values["messages"][-1]
        return events, state, ToolMessage

    def test_finished_event_carries_the_message(self) -> None:
        events, state, ToolMessage = self._run()
        self.assertEqual([event["event"] for event in events], ["tool-started", "tool-finished"])
        started, finished = events
        self.assertEqual(started["tool_name"], "add")
        self.assertEqual(started["input"], {"a": 1, "b": 2})

        output = finished["output"]
        self.assertIsInstance(output, ToolMessage)
        self.assertEqual(output.content, "3")
        self.assertEqual(output.name, "add")
        self.assertEqual(output.tool_call_id, "c1")

    def test_finished_event_and_state_share_the_message_id(self) -> None:
        events, state, _ = self._run()
        self.assertEqual(events[-1]["output"].id, state.id)


class FaultToleranceTest(unittest.TestCase):
    """Retry policies are opt-in per exception type, as in LangGraph."""

    def test_retry_on_absorbs_the_listed_exception(self) -> None:
        calls = {"n": 0}

        def flaky(state):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("boom")
            return {"n": calls["n"]}

        graph = langgraph_rs.StateGraph({"n": "last_value"})
        graph.add_node(
            "flaky",
            flaky,
            retry_policy=langgraph_rs.RetryPolicy(
                max_attempts=3, initial_interval=0.001, retry_on=(RuntimeError,)
            ),
        )
        graph.add_edge(langgraph_rs.START, "flaky")
        graph.add_edge("flaky", langgraph_rs.END)

        self.assertEqual(graph.compile().invoke({"n": 0}), {"n": 3})

    def test_without_retry_on_nothing_is_retried(self) -> None:
        calls = {"n": 0}

        def flaky(state):
            calls["n"] += 1
            raise RuntimeError("boom")

        graph = langgraph_rs.StateGraph({"n": "last_value"})
        graph.add_node(
            "flaky",
            flaky,
            retry_policy=langgraph_rs.RetryPolicy(max_attempts=3, initial_interval=0.001),
        )
        graph.add_edge(langgraph_rs.START, "flaky")
        graph.add_edge("flaky", langgraph_rs.END)

        with self.assertRaises(Exception):
            graph.compile().invoke({"n": 0})
        self.assertEqual(calls["n"], 1)

class RouterDestinationTest(unittest.TestCase):
    """A router must name a destination; `None` is a bug, an empty list means "stop"."""

    def _graph(self, router):
        graph = langgraph_rs.StateGraph({"n": "last_value"})
        graph.add_node("a", lambda state: {"n": 1})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_conditional_edges("a", router)
        return graph.compile()

    def test_none_raises_like_langgraph(self) -> None:
        with self.assertRaises(ValueError) as caught:
            self._graph(lambda state: None).invoke({"n": 0})
        self.assertIn("Branch did not return a valid destination", str(caught.exception))

    def test_empty_list_stops_the_run(self) -> None:
        self.assertEqual(self._graph(lambda state: []).invoke({"n": 0}), {"n": 1})

    def test_end_stops_the_run(self) -> None:
        self.assertEqual(
            self._graph(lambda state: langgraph_rs.END).invoke({"n": 0}), {"n": 1}
        )

class ResumeEventStreamTest(unittest.TestCase):
    """`stream_events(Command(resume=...))` reports the resumed state, not an empty one."""

    def _paused(self, thread: str):
        graph = langgraph_rs.StateGraph({"answer": "last_value"})
        graph.add_node("ask", lambda state: {"answer": langgraph_rs.interrupt("approve?")})
        graph.add_edge(langgraph_rs.START, "ask")
        graph.add_edge("ask", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        config = {"configurable": {"thread_id": thread}}
        app.invoke({"answer": ""}, config)
        return app, config

    def test_sync_values_and_output_follow_the_resume(self) -> None:
        app, config = self._paused("resume-sync")
        with app.stream_events(langgraph_rs.Command(resume="yes"), config, version="v3") as run:
            self.assertEqual(list(run.values), [{"answer": ""}, {"answer": "yes"}])
            self.assertEqual(run.output, {"answer": "yes"})

    def test_async_values_follow_the_resume(self) -> None:
        app, config = self._paused("resume-async")

        async def collect():
            run = await app.astream_events(
                langgraph_rs.Command(resume="yes"), config, version="v3"
            )
            return [value async for value in run.values]

        self.assertEqual(asyncio.run(collect()), [{"answer": ""}, {"answer": "yes"}])

class RouterCommandTest(unittest.TestCase):
    """A `Command` returned from a router is ignored with a warning, as LangGraph does."""

    def test_command_from_router_is_ignored(self) -> None:
        graph = langgraph_rs.StateGraph({"v": "last_value"})
        graph.add_node("a", lambda state: {"v": 1})
        graph.add_node("b", lambda state: {"v": 2})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_conditional_edges(
            "a", lambda state: langgraph_rs.Command(update={"v": 99}, goto="b")
        )
        graph.add_edge("b", langgraph_rs.END)

        # The update never reaches the state: the run ends after `a`.
        self.assertEqual(graph.compile().invoke({"v": 0}), {"v": 1})

class ChannelDefaultsTest(unittest.TestCase):
    """A schema entry may be a literal default, and nodes see it from the first super-step."""

    def test_literal_default_reaches_the_node(self) -> None:
        seen: dict = {}
        graph = langgraph_rs.StateGraph({"count": 0, "log": "append"})

        def node(state):
            seen.update({"count": state["count"], "log": state["log"]})
            return {"count": state["count"] + 1}

        graph.add_node("bump", node)
        graph.add_edge(langgraph_rs.START, "bump")
        graph.add_edge("bump", langgraph_rs.END)
        app = graph.compile()

        self.assertEqual(app.invoke({}), {"count": 1, "log": []})
        self.assertEqual(seen, {"count": 0, "log": []})

    def test_input_overrides_the_declared_default(self) -> None:
        graph = langgraph_rs.StateGraph({"count": 0})
        graph.add_node("bump", lambda state: {"count": state["count"] + 1})
        graph.add_edge(langgraph_rs.START, "bump")
        graph.add_edge("bump", langgraph_rs.END)
        self.assertEqual(graph.compile().invoke({"count": 41}), {"count": 42})


class MessageCoercionTest(unittest.TestCase):
    """`messages` writes accept tuples and role dicts, as LangGraph's `add_messages` does."""

    def test_node_writes_are_converted(self) -> None:
        graph = langgraph_rs.StateGraph({"messages": langgraph_rs.graph.message.add_messages})
        graph.add_node(
            "n",
            lambda state: {
                "messages": [("user", "hi"), {"role": "assistant", "content": "hello"}]
            },
        )
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)

        out = graph.compile().invoke({"messages": []})
        self.assertEqual([(m.type, m.content) for m in out["messages"]], [("human", "hi"), ("ai", "hello")])

    def test_add_messages_converts_directly(self) -> None:
        merged = langgraph_rs.graph.message.add_messages([], [("user", "hi")])
        self.assertEqual([(m.type, m.content) for m in merged], [("human", "hi")])
