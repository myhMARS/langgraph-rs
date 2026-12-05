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


class ChannelSemanticsRegressionTest(unittest.TestCase):
    """Channel behaviour verified against LangGraph's channel classes."""

    def test_input_checkpoint_carries_the_start_task_result(self):
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", lambda state: {"value": state["value"] + 1})
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        config = {"configurable": {"thread_id": "start-result"}}
        app.invoke({"value": 0}, config)
        history = list(app.get_state_history(config))
        input_row = history[-1]
        self.assertEqual(input_row.metadata["source"], "input")
        self.assertEqual(
            [(task.name, task.result) for task in input_row.tasks],
            [("__start__", {"value": 0})],
        )

    def _ephemeral_app(self, guard=None):
        from langgraph_rs.channels import EphemeralValue

        channel = EphemeralValue(object) if guard is None else EphemeralValue(object, guard=guard)
        State = TypedDict("State", {"value": Annotated[object, channel]})
        graph = langgraph_rs.StateGraph(State)
        self.calls = []

        def a(state):
            self.calls.append(("a", state.get("value")))
            return {"value": "a"}

        def b(state):
            self.calls.append(("b", state.get("value")))
            return {"value": "b"}

        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", langgraph_rs.END)
        return graph.compile(checkpointer=langgraph_rs.InMemorySaver())

    def test_ephemeral_value_is_visible_in_the_checkpoint_of_its_step(self):
        app = self._ephemeral_app()
        # `b` runs in the superstep after `a`, so LangGraph clears `a`'s write before it.
        config = {"configurable": {"thread_id": "ephemeral"}}
        app.invoke({"value": None}, config)
        self.assertEqual(self.calls, [("a", None), ("b", None)])
        history = list(app.get_state_history(config))
        self.assertEqual(history[0].values, {"value": "b"})
        self.assertEqual(history[1].values, {"value": "a"})

    def test_ephemeral_guard_false_accepts_parallel_writes(self):
        from langgraph_rs.channels import EphemeralValue

        State = TypedDict("State", {"value": Annotated[object, EphemeralValue(object, guard=False)]})
        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge(langgraph_rs.START, "b")
        graph.add_edge("a", langgraph_rs.END)
        graph.add_edge("b", langgraph_rs.END)
        self.assertIn(graph.compile().invoke({"value": 0})["value"], (1, 2))

    def test_ephemeral_guard_true_uses_langgraphs_message(self):
        from langgraph_rs.channels import EphemeralValue
        from langgraph_rs.errors import InvalidUpdateError

        State = TypedDict("State", {"value": Annotated[object, EphemeralValue(object)]})
        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge(langgraph_rs.START, "b")
        graph.add_edge("a", langgraph_rs.END)
        graph.add_edge("b", langgraph_rs.END)
        with self.assertRaises(InvalidUpdateError) as raised:
            graph.compile().invoke({"value": 0})
        self.assertEqual(
            str(raised.exception),
            "At key 'value': EphemeralValue(guard=True) can receive only one value per step. "
            "Use guard=False if you want to store any one of multiple values.",
        )

    def test_untracked_value_is_not_in_the_task_result(self):
        from langgraph_rs.channels import UntrackedValue

        State = TypedDict(
            "State",
            {"value": int, "scratch": Annotated[object, UntrackedValue(object)]},
        )
        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", lambda state: {"value": 1, "scratch": "x"})
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        config = {"configurable": {"thread_id": "untracked"}}
        app.invoke({"value": 0}, config)
        history = list(app.get_state_history(config))
        self.assertEqual(history[1].tasks[0].result, {"value": 1})
        self.assertEqual(history[0].values, {"value": 1})

    def test_an_empty_topic_input_is_not_a_value(self):
        from langgraph_rs.channels import Topic

        State = TypedDict("State", {"log": Annotated[list, Topic(str, accumulate=True)]})
        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", lambda state: {"log": ["x"]})
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        config = {"configurable": {"thread_id": "topic"}}
        app.invoke({"log": []}, config)
        history = list(app.get_state_history(config))
        self.assertEqual(history[0].values, {"log": ["x"]})
        self.assertEqual(history[1].values, {})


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


class SnapshotAndStreamingRegressionTest(unittest.TestCase):
    """Snapshot addressing, history paging and v2 stream shapes verified against LangGraph."""

    @staticmethod
    def _linear():
        class State(TypedDict, total=False):
            value: int

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": state["value"] + 1})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", langgraph_rs.END)
        return graph.compile(checkpointer=langgraph_rs.InMemorySaver())

    def test_update_state_on_an_empty_thread(self) -> None:
        app = self._linear()
        cfg = {"configurable": {"thread_id": "empty-update"}}
        app.update_state(cfg, {"value": 5})
        snapshot = app.get_state(cfg)
        self.assertEqual(snapshot.values, {"value": 5})
        self.assertEqual(snapshot.next, ("a",))
        self.assertEqual(snapshot.metadata, {"source": "update", "step": 0, "parents": {}})
        self.assertEqual(snapshot.parent_config, None)

    def test_update_state_addresses_a_checkpoint(self) -> None:
        app = self._linear()
        cfg = {"configurable": {"thread_id": "fork-update"}}
        app.invoke({"value": 0}, cfg)
        history = list(app.get_state_history(cfg))
        older = history[2].config
        app.update_state(older, {"value": 99}, as_node="a")
        latest = app.get_state(cfg)
        self.assertEqual(latest.values, {"value": 99})
        self.assertEqual(latest.metadata["step"], 1)
        self.assertEqual(latest.metadata["source"], "update")

    def test_history_with_a_checkpoint_id_returns_that_row(self) -> None:
        app = self._linear()
        cfg = {"configurable": {"thread_id": "history-cid"}}
        app.invoke({"value": 0}, cfg)
        history = list(app.get_state_history(cfg))
        addressed = list(app.get_state_history(history[2].config))
        self.assertEqual(len(addressed), 1)
        self.assertEqual(addressed[0].config, history[2].config)

    def test_before_page_keeps_the_boundary_task_result(self) -> None:
        app = self._linear()
        cfg = {"configurable": {"thread_id": "history-before"}}
        app.invoke({"value": 0}, cfg)
        history = list(app.get_state_history(cfg))
        page = list(app.get_state_history(cfg, before=history[2].config, limit=2))
        by_id = {item.config["configurable"]["checkpoint_id"]: item for item in history}
        paged = page[0].config["configurable"]["checkpoint_id"]
        self.assertIsNotNone(page[0].tasks[0].result)
        self.assertEqual(page[0].tasks[0].result, by_id[paged].tasks[0].result)

    def test_v2_updates_parts_match_langgraph_keys(self) -> None:
        app = self._linear()
        cfg = {"configurable": {"thread_id": "v2-parts"}}
        parts = list(
            app.stream({"value": 0}, cfg, stream_mode=["values", "updates"], version="v2")
        )
        self.assertEqual({part["type"] for part in parts}, {"values", "updates"})
        for part in parts:
            self.assertNotIn("step", part)
            self.assertNotIn("task_id", part)

    def test_pause_values_chunk_carries_the_interrupt_marker(self) -> None:
        class State(TypedDict, total=False):
            value: int

        def ask(state):
            return {"value": langgraph_rs.interrupt({"question": "ok"})}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("ask", ask)
        graph.add_edge(langgraph_rs.START, "ask")
        graph.add_edge("ask", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "pause-marker"}}
        chunks = list(app.stream({}, cfg, stream_mode="values"))
        self.assertIn("__interrupt__", chunks[0])
        self.assertEqual(chunks[0]["__interrupt__"][0].value, {"question": "ok"})

    def test_functional_task_accepts_multiple_arguments(self) -> None:
        @langgraph_rs.task
        def add(left, right):
            return left + right

        @langgraph_rs.entrypoint
        def work(state):
            return {"value": add(state["value"], 2).result()}

        self.assertEqual(work.invoke({"value": 1}), {"value": 3})

    def test_store_search_keeps_insertion_order(self) -> None:
        store = langgraph_rs.InMemoryStore()
        store.put(("users", "1"), "a", {"v": 1})
        store.put(("users", "2"), "b", {"v": 2})
        store.put(("teams", "1"), "c", {"v": 3})
        self.assertEqual(
            [item.namespace for item in store.search(())],
            [("users", "1"), ("users", "2"), ("teams", "1")],
        )


class NodeFeatureRegressionTest(unittest.TestCase):
    """Managed values, per-node input schemas and deferred nodes."""

    def test_managed_values_are_injected(self) -> None:
        from langgraph_rs.managed import IsLastStep, RemainingSteps

        State = TypedDict(
            "State",
            {
                "remaining_steps": RemainingSteps,
                "is_last_step": IsLastStep,
                "log": Annotated[list, op.add],
            },
            total=False,
        )

        def step(state):
            return {"log": [(state.get("remaining_steps"), state.get("is_last_step"))]}

        def route(state):
            remaining = state.get("remaining_steps")
            return "step" if isinstance(remaining, int) and remaining > 1 else langgraph_rs.END

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("step", step)
        graph.add_edge(langgraph_rs.START, "step")
        graph.add_conditional_edges("step", route, ["step", langgraph_rs.END])
        output = graph.compile().invoke({"log": []}, {"recursion_limit": 5})
        self.assertEqual(
            output["log"], [[4, False], [3, False], [2, False], [1, True]]
        )
        self.assertNotIn("remaining_steps", output)

    def test_node_input_schema_filters_the_state(self) -> None:
        class Full(TypedDict, total=False):
            a: int
            b: str
            seen: list

        class Sub(TypedDict, total=False):
            a: int

        def node(state):
            return {"seen": sorted(state)}

        graph = langgraph_rs.StateGraph(Full)
        graph.add_node("n", node, input_schema=Sub)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        self.assertEqual(graph.compile().invoke({"a": 1, "b": "x"})["seen"], ["a"])

    def test_a_deferred_node_runs_after_its_superstep(self) -> None:
        class State(TypedDict, total=False):
            a: int
            seen: object

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("first", lambda state: {"a": 1})
        graph.add_node("second", lambda state: {"seen": state.get("a")}, defer=True)
        graph.add_edge(langgraph_rs.START, "first")
        graph.add_edge(langgraph_rs.START, "second")
        graph.add_edge("first", langgraph_rs.END)
        graph.add_edge("second", langgraph_rs.END)
        self.assertEqual(graph.compile().invoke({})["seen"], 1)

    def test_config_parameter_receives_user_configurable(self) -> None:
        class State(TypedDict, total=False):
            value: str

        def node(state, config):
            return {"value": str(config["configurable"].get("tag"))}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        output = graph.compile().invoke(
            {"value": ""}, {"configurable": {"tag": "x"}}
        )
        self.assertEqual(output["value"], "x")

    def test_entrypoint_final_and_previous(self) -> None:
        @langgraph_rs.entrypoint(checkpointer=langgraph_rs.InMemorySaver())
        def work(number, *, previous=None):
            return langgraph_rs.entrypoint.final(
                value={"previous": previous}, save=2 * number
            )

        cfg = {"configurable": {"thread_id": "final-previous"}}
        self.assertEqual(work.invoke(3, cfg), {"previous": None})
        self.assertEqual(work.invoke(1, cfg), {"previous": 6})

    def test_input_schema_keeps_previous_node_writes(self) -> None:
        class State(TypedDict, total=False):
            a: int
            b: int

        class Input(TypedDict, total=False):
            a: int

        seen = []

        def node(state):
            seen.append(dict(state))
            return {"a": state["a"] + 1, "b": 10}

        graph = langgraph_rs.StateGraph(State, input_schema=Input)
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "input-schema-merge"}}
        app.invoke({"a": 1, "b": 99}, cfg)
        app.invoke({"a": 5}, cfg)
        self.assertEqual(seen[0], {"a": 1})
        self.assertEqual(seen[1], {"a": 5, "b": 10})
        self.assertEqual(app.get_state(cfg).values, {"a": 6, "b": 10})

    def test_message_graph_rebuilds_messages_cleanly(self) -> None:
        from langchain_core.messages import AIMessage, HumanMessage

        graph = langgraph_rs.MessageGraph()
        graph.add_node("n", lambda messages: [AIMessage(content="hi")])
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        output = graph.compile().invoke([HumanMessage(content="u")])
        self.assertIsInstance(output[-1], AIMessage)
        self.assertEqual(output[-1].content, "hi")
        self.assertEqual(output[-1].additional_kwargs, {})

    def test_functional_task_cache_policy(self) -> None:
        from langgraph_rs.cache.memory import InMemoryCache

        calls = {"count": 0}

        @langgraph_rs.task(cache_policy=langgraph_rs.CachePolicy(ttl=60))
        def double(value):
            calls["count"] += 1
            return value * 2

        @langgraph_rs.entrypoint(cache=InMemoryCache())
        def work(state):
            return {"value": double(state["value"]).result()}

        self.assertEqual(work.invoke({"value": 3}), {"value": 6})
        self.assertEqual(work.invoke({"value": 3}), {"value": 6})
        self.assertEqual(work.invoke({"value": 4}), {"value": 8})
        self.assertEqual(calls["count"], 2)

    def test_runtime_execution_info_reports_the_task(self) -> None:
        seen = {}

        def node(state, runtime):
            info = runtime.execution_info
            seen.update(
                attempt=info.node_attempt,
                task=bool(info.task_id),
                thread=info.thread_id,
                ns=info.checkpoint_ns,
            )
            return {"value": 1}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        app.invoke({"value": 0}, {"configurable": {"thread_id": "exec-info"}})
        self.assertEqual(seen["attempt"], 1)
        self.assertTrue(seen["task"])
        self.assertEqual(seen["thread"], "exec-info")
        self.assertIn(":", seen["ns"])

    def test_execution_info_node_attempt_increments(self) -> None:
        class Flaky(Exception):
            pass

        attempts = []

        def node(state, runtime):
            attempts.append(runtime.execution_info.node_attempt)
            if len(attempts) < 3:
                raise Flaky("boom")
            return {"value": 3}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", node, retry_policy=langgraph_rs.RetryPolicy(max_attempts=3))
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        self.assertEqual(graph.compile().invoke({"value": 0}), {"value": 3})
        self.assertEqual(attempts, [1, 2, 3])

    def test_child_checkpoint_records_its_parent(self) -> None:
        def ask(state):
            return {"value": langgraph_rs.interrupt("q")}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("ask", ask)
        child_graph.set_entry_point("ask")
        child_graph.set_finish_point("ask")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-parent"}}
        app.invoke({"value": 1}, cfg)
        snapshot = app.get_state(cfg, subgraphs=True)
        nested = snapshot.tasks[0].state
        self.assertEqual(
            nested.metadata["parents"],
            {"": snapshot.config["configurable"]["checkpoint_id"]},
        )

    def test_builder_exposes_its_schemas(self) -> None:
        class State(TypedDict, total=False):
            value: int

        class Input(TypedDict, total=False):
            value: int

        graph = langgraph_rs.StateGraph(State, input_schema=Input)
        self.assertIs(graph.state_schema, State)
        self.assertIs(graph.input_schema, Input)
        self.assertIs(graph.output_schema, State)
        self.assertIsNone(graph.context_schema)


    def test_state_history_is_a_lazy_iterator(self) -> None:
        import types

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", lambda state: {"value": state["value"] + 1})
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "history-iterator"}}
        app.invoke({"value": 0}, cfg)
        history = app.get_state_history(cfg)
        self.assertIsInstance(history, types.GeneratorType)
        self.assertGreaterEqual(len(list(history)), 1)

    def test_runtime_heartbeat_refreshes_the_idle_timeout(self) -> None:
        async def node(state, runtime):
            for _ in range(3):
                await asyncio.sleep(0.06)
                runtime.heartbeat()
            return {"value": 1}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node(
            "n", node, timeout=langgraph_rs.TimeoutPolicy(idle_timeout=0.15)
        )
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        self.assertEqual(
            asyncio.run(graph.compile().ainvoke({"value": 0})), {"value": 1}
        )

    def test_update_state_in_a_child_namespace(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        def inner(state):
            return {"value": state["value"] + 10}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("pause", pause)
        child_graph.add_node("inner", inner)
        child_graph.set_entry_point("pause")
        child_graph.add_edge("pause", "inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-update"}}
        app.invoke({"value": 1}, cfg)
        namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        target = {
            "configurable": {
                "thread_id": "child-update",
                "checkpoint_ns": namespace,
            }
        }
        returned = app.update_state(target, {"value": 50}, as_node="pause")
        self.assertEqual(app.get_state(target).values, {"value": 50})
        self.assertEqual(
            set(returned["configurable"]["checkpoint_map"]), {"", namespace}
        )
        self.assertEqual(
            returned["configurable"]["checkpoint_map"][namespace],
            returned["configurable"]["checkpoint_id"],
        )

    def test_send_can_target_a_subgraph(self) -> None:
        def route(state):
            return [langgraph_rs.Send("child", {"value": 7})]

        def inner(state):
            return {"value": state["value"] + 1}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("inner", inner)
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("router", lambda state: {})
        graph.add_node("child", child)
        graph.set_entry_point("router")
        graph.add_conditional_edges("router", route)
        graph.add_edge("child", langgraph_rs.END)
        self.assertEqual(graph.compile().invoke({"value": 1}), {"value": 8})

    def test_update_state_at_a_child_checkpoint(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("pause", pause)
        child_graph.set_entry_point("pause")
        child_graph.set_finish_point("pause")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-update-at"}}
        app.invoke({"value": 1}, cfg)
        namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        child_cfg = {
            "configurable": {"thread_id": "child-update-at", "checkpoint_ns": namespace}
        }
        checkpoint_id = app.get_state(child_cfg).config["configurable"][
            "checkpoint_id"
        ]
        target = {
            "configurable": {
                "thread_id": "child-update-at",
                "checkpoint_ns": namespace,
                "checkpoint_id": checkpoint_id,
            }
        }
        returned = app.update_state(target, {"value": 60}, as_node="pause")
        self.assertEqual(app.get_state(child_cfg).values, {"value": 60})
        self.assertNotEqual(
            returned["configurable"]["checkpoint_id"], checkpoint_id
        )
        self.assertEqual(
            set(returned["configurable"]["checkpoint_map"]), {"", namespace}
        )

    def test_update_state_by_a_child_task_id(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("pause", pause)
        child_graph.set_entry_point("pause")
        child_graph.set_finish_point("pause")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-update-task"}}
        app.invoke({"value": 1}, cfg)
        namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        child_cfg = {
            "configurable": {
                "thread_id": "child-update-task",
                "checkpoint_ns": namespace,
            }
        }
        task_id = app.get_state(child_cfg).tasks[0].id
        target = {
            "configurable": {
                "thread_id": "child-update-task",
                "checkpoint_ns": namespace,
            }
        }
        returned = app.update_state(target, {"value": 60}, task_id=task_id)
        self.assertEqual(app.get_state(child_cfg).values, {"value": 60})
        self.assertEqual(
            set(returned["configurable"]["checkpoint_map"]), {"", namespace}
        )

    def test_bulk_update_state_in_a_child_namespace(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("pause", pause)
        child_graph.set_entry_point("pause")
        child_graph.set_finish_point("pause")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-bulk"}}
        app.invoke({"value": 1}, cfg)
        namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        child_cfg = {
            "configurable": {
                "thread_id": "child-bulk",
                "checkpoint_ns": namespace,
            }
        }
        target = {
            "configurable": {
                "thread_id": "child-bulk",
                "checkpoint_ns": namespace,
            }
        }
        returned = app.bulk_update_state(target, [[({"value": 60}, "pause", None)]])
        self.assertEqual(app.get_state(child_cfg).values, {"value": 60})
        self.assertEqual(
            set(returned["configurable"]["checkpoint_map"]), {"", namespace}
        )

    def test_child_namespace_history_before_and_filter(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("pause", pause)
        child_graph.set_entry_point("pause")
        child_graph.set_finish_point("pause")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "child-history"}}
        app.invoke({"value": 1}, cfg)
        namespace = app.get_state(cfg, subgraphs=True).tasks[0].state.config[
            "configurable"
        ]["checkpoint_ns"]
        child_cfg = {
            "configurable": {
                "thread_id": "child-history",
                "checkpoint_ns": namespace,
            }
        }
        rows = list(app.get_state_history(child_cfg))
        filtered = list(
            app.get_state_history(child_cfg, limit=1, filter={"source": "loop"})
        )
        older = list(
            app.get_state_history(
                child_cfg,
                before=rows[0].config,
                limit=1,
                filter={"source": "input"},
            )
        )
        self.assertEqual([row.metadata["source"] for row in filtered], ["loop"])
        self.assertEqual([row.metadata["source"] for row in older], ["input"])

    def test_runtime_context_flows_into_a_subgraph(self) -> None:
        class Context(TypedDict, total=False):
            user: str

        def child_node(state, runtime):
            return {"value": runtime.context["user"]}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"}, context_schema=Context)
        child_graph.add_node("inner", child_node)
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"}, context_schema=Context)
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        self.assertEqual(
            parent.compile().invoke({"value": ""}, context={"user": "ada"}),
            {"value": "ada"},
        )

    def test_get_store_works_inside_a_subgraph(self) -> None:
        def child_node(state):
            store = langgraph_rs.get_store()
            store.put(("mem",), "k", {"v": 1})
            item = store.get(("mem",), "k")
            return {"value": item.value["v"] if item else 0}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("inner", child_node)
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        self.assertEqual(
            parent.compile(store=langgraph_rs.InMemoryStore()).invoke({"value": 0}),
            {"value": 1},
        )

    def test_async_context_flows_into_a_subgraph(self) -> None:
        class Context(TypedDict, total=False):
            user: str

        async def child_node(state, runtime):
            return {"value": runtime.context["user"]}

        child_graph = langgraph_rs.StateGraph({"value": "last_value"}, context_schema=Context)
        child_graph.add_node("inner", child_node)
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"}, context_schema=Context)
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        self.assertEqual(
            asyncio.run(
                parent.compile().ainvoke({"value": ""}, context={"user": "ada"})
            ),
            {"value": "ada"},
        )

    def test_context_keeps_the_callers_object_identity(self) -> None:
        class Context(TypedDict, total=False):
            seen: str

        def first(state, runtime):
            runtime.context["seen"] = "a"
            return {"value": "first"}

        def second(state, runtime):
            return {"value": runtime.context.get("seen", "missing")}

        graph = langgraph_rs.StateGraph(
            {"value": "last_value"}, context_schema=Context
        )
        graph.add_node("first", first)
        graph.add_node("second", second)
        graph.set_entry_point("first")
        graph.add_edge("first", "second")
        graph.set_finish_point("second")
        context = {"seen": ""}
        self.assertEqual(
            graph.compile().invoke({"value": ""}, context=context),
            {"value": "a"},
        )
        self.assertEqual(context, {"seen": "a"})

    def test_pydantic_context_schema_coerces_the_mapping(self) -> None:
        from pydantic import BaseModel

        class Context(BaseModel):
            user: str

        def node(state, runtime):
            return {"value": runtime.context.user}

        graph = langgraph_rs.StateGraph(
            {"value": "last_value"}, context_schema=Context
        )
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        self.assertEqual(
            graph.compile().invoke({"value": ""}, context={"user": "ada"}),
            {"value": "ada"},
        )

    def test_dataclass_context_schema_coerces_the_mapping(self) -> None:
        from dataclasses import dataclass

        @dataclass
        class Context:
            user: str

        def node(state, runtime):
            return {"value": runtime.context.user}

        graph = langgraph_rs.StateGraph(
            {"value": "last_value"}, context_schema=Context
        )
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        self.assertEqual(
            graph.compile().invoke({"value": ""}, context={"user": "ada"}),
            {"value": "ada"},
        )

    def test_resume_uses_the_resume_calls_context(self) -> None:
        class Context(TypedDict, total=False):
            user: str

        class State(TypedDict, total=False):
            log: Annotated[list, lambda left, right: left + right]
            value: int

        def node(state, runtime):
            langgraph_rs.interrupt("q")
            return {"log": [repr(runtime.context)]}

        graph = langgraph_rs.StateGraph(State, context_schema=Context)
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "ctx-resume"}}
        app.invoke({"log": []}, cfg, context={"user": "ada"})
        self.assertEqual(
            app.invoke(langgraph_rs.Command(resume="x"), cfg),
            {"log": ["None"]},
        )

    def test_async_pydantic_context_schema_coerces_the_mapping(self) -> None:
        from pydantic import BaseModel

        class Context(BaseModel):
            user: str

        async def node(state, runtime):
            return {"value": runtime.context.user}

        graph = langgraph_rs.StateGraph(
            {"value": "last_value"}, context_schema=Context
        )
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        self.assertEqual(
            asyncio.run(
                graph.compile().ainvoke({"value": ""}, context={"user": "ada"})
            ),
            {"value": "ada"},
        )

    def test_tool_node_injects_tool_runtime_context(self) -> None:
        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool
        from langgraph_rs.graph.message import add_messages
        from langgraph_rs.prebuilt import ToolNode, ToolRuntime

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        def who(runtime):
            """Return the runtime context."""
            return str(runtime.context)

        who.__annotations__ = {"runtime": ToolRuntime, "return": str}
        who_tool = tool(who)

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("tools", ToolNode([who_tool]))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        message = AIMessage(
            content="",
            tool_calls=[{"name": "who", "args": {}, "id": "call-1"}],
        )
        result = graph.compile().invoke(
            {"messages": [message]}, context={"user": "ada"}
        )
        last = result["messages"][-1]
        content = last["content"] if isinstance(last, dict) else last.content
        self.assertEqual(content, "{'user': 'ada'}")

    def test_tool_runtime_exposes_the_run_context(self) -> None:
        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool
        from langgraph_rs.prebuilt import ToolNode, ToolRuntime

        captured = {}

        def info(runtime):
            """Describe the runtime."""
            message = runtime.state["messages"][0]
            captured.update(
                {
                    "type": type(message).__name__,
                    "tool_call_id": runtime.tool_call_id,
                    "tools": [item.name for item in runtime.tools],
                    "attempt": runtime.execution_info.node_attempt,
                    "ns": runtime.execution_info.checkpoint_ns,
                    "thread": runtime.config["configurable"]["thread_id"],
                    "context": runtime.context,
                    "has_store": runtime.store is not None,
                    "has_writer": callable(runtime.stream_writer),
                }
            )
            return "ok"

        info.__annotations__ = {"runtime": ToolRuntime, "return": str}
        info_tool = tool(info)

        graph = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        graph.add_node("tools", ToolNode([info_tool]))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        app = graph.compile(
            checkpointer=langgraph_rs.InMemorySaver(),
            store=langgraph_rs.InMemoryStore(),
        )
        message = AIMessage(
            content="",
            tool_calls=[{"name": "info", "args": {}, "id": "call-1"}],
        )
        app.invoke(
            {"messages": [message]},
            {"configurable": {"thread_id": "runtime-fields"}},
            context={"user": "ada"},
        )
        self.assertEqual(captured["type"], "AIMessage")
        self.assertEqual(captured["tool_call_id"], "call-1")
        self.assertEqual(captured["tools"], ["info"])
        self.assertEqual(captured["attempt"], 1)
        self.assertTrue(captured["ns"].startswith("tools:"))
        self.assertEqual(captured["thread"], "runtime-fields")
        self.assertEqual(captured["context"], {"user": "ada"})
        self.assertTrue(captured["has_store"])
        self.assertTrue(captured["has_writer"])

    def test_injected_state_receives_message_objects(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool
        from langgraph_rs.prebuilt import InjectedState, ToolNode

        def read(state):
            """Report the message type."""
            return type(state["messages"][0]).__name__

        read.__annotations__ = {
            "state": Annotated[dict, InjectedState],
            "return": str,
        }
        read_tool = tool(read)

        graph = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        graph.add_node("tools", ToolNode([read_tool]))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        message = AIMessage(
            content="",
            tool_calls=[{"name": "read", "args": {}, "id": "call-1"}],
        )
        result = graph.compile().invoke({"messages": [message]})
        last = result["messages"][-1]
        self.assertEqual(last.content, "AIMessage")

    def test_tool_runtime_stream_writer_emits_custom_chunks(self) -> None:
        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool
        from langgraph_rs.prebuilt import ToolNode, ToolRuntime

        def tick(runtime):
            """Emit one chunk."""
            runtime.stream_writer({"tick": 1})
            return "ok"

        tick.__annotations__ = {"runtime": ToolRuntime, "return": str}
        tick_tool = tool(tick)

        graph = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        graph.add_node("tools", ToolNode([tick_tool]))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        message = AIMessage(
            content="",
            tool_calls=[{"name": "tick", "args": {}, "id": "call-1"}],
        )
        chunks = list(
            graph.compile().stream(
                {"messages": [message]}, stream_mode="custom"
            )
        )
        self.assertEqual(chunks, [{"tick": 1}])

    def test_injected_store_receives_the_run_store(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool
        from langgraph_rs.prebuilt import InjectedStore, ToolNode
        from langgraph_rs.store.base import BaseStore

        def remember(value, store):
            """Store a value and read it back."""
            store.put(("mem",), "k", {"v": value})
            return store.get(("mem",), "k").value["v"]

        remember.__annotations__ = {
            "value": str,
            "store": Annotated[BaseStore, InjectedStore],
            "return": str,
        }
        remember_tool = tool(remember)

        graph = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        graph.add_node("tools", ToolNode([remember_tool]))
        graph.set_entry_point("tools")
        graph.set_finish_point("tools")
        message = AIMessage(
            content="",
            tool_calls=[
                {"name": "remember", "args": {"value": "ada"}, "id": "call-1"}
            ],
        )
        result = graph.compile(store=langgraph_rs.InMemoryStore()).invoke(
            {"messages": [message]}
        )
        self.assertEqual(result["messages"][-1].content, "ada")

    def test_compiled_subgraph_under_a_messages_parent(self) -> None:
        from langchain_core.messages import AIMessage

        def child_node(state):
            return {"messages": [AIMessage(content="child")]}

        child_graph = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        child_graph.add_node("inner", child_node)
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph(langgraph_rs.MessagesState)
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        result = parent.compile().invoke(
            {"messages": [AIMessage(content="parent")]}
        )
        self.assertEqual(
            [message.content for message in result["messages"]],
            ["parent", "child"],
        )

    def test_get_graph_xray_expands_subgraphs(self) -> None:
        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("inner", lambda state: {"value": 1})
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        graph = parent.compile().get_graph(xray=True)
        self.assertIn("child:inner", [str(node) for node in graph.nodes])
        self.assertEqual(graph.nodes["child:inner"].name, "inner")
        self.assertIn(
            ("__start__", "child:inner"),
            [(str(edge.source), str(edge.target)) for edge in graph.edges],
        )

    def test_get_graph_xray_accepts_a_depth(self) -> None:
        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("inner", lambda state: {"value": 1})
        grandchild_graph.set_entry_point("inner")
        grandchild_graph.set_finish_point("inner")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("sub", grandchild)
        child_graph.set_entry_point("sub")
        child_graph.set_finish_point("sub")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile()

        shallow = [str(node) for node in app.get_graph(xray=1).nodes]
        deep = [str(node) for node in app.get_graph(xray=2).nodes]
        self.assertIn("child:sub", shallow)
        self.assertNotIn("child:sub:inner", shallow)
        self.assertIn("child:sub:inner", deep)

    def test_get_subgraphs_returns_compiled_facades(self) -> None:
        from langgraph_rs.graph.state import CompiledStateGraph

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("inner", lambda state: {"value": 1})
        child_graph.set_entry_point("inner")
        child_graph.set_finish_point("inner")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile()

        subs = dict(app.get_subgraphs())
        self.assertIsInstance(subs["child"], CompiledStateGraph)
        self.assertIn("inner", [str(node) for node in subs["child"].get_graph().nodes])

        async def collect():
            return {
                name: subgraph
                async for name, subgraph in app.aget_subgraphs()
            }

        async_subs = asyncio.run(collect())
        self.assertIsInstance(async_subs["child"], CompiledStateGraph)

    def test_get_subgraphs_namespace_and_recurse(self) -> None:
        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("inner", lambda state: {"value": 1})
        grandchild_graph.set_entry_point("inner")
        grandchild_graph.set_finish_point("inner")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("sub", grandchild)
        child_graph.set_entry_point("sub")
        child_graph.set_finish_point("sub")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile()

        self.assertEqual(
            [name for name, _ in app.get_subgraphs(recurse=True)],
            ["child", "child|sub"],
        )
        self.assertEqual(
            [name for name, _ in app.get_subgraphs(namespace="child", recurse=True)],
            ["child"],
        )
        self.assertEqual(
            [
                name
                for name, _ in app.get_subgraphs(
                    namespace="child|sub", recurse=True
                )
            ],
            ["child|sub"],
        )

    def test_aget_subgraphs_mirrors_namespace_and_recurse(self) -> None:
        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("inner", lambda state: {})
        grandchild_graph.set_entry_point("inner")
        grandchild_graph.set_finish_point("inner")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("sub", grandchild)
        child_graph.set_entry_point("sub")
        child_graph.set_finish_point("sub")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile()

        async def collect(**option):
            return [
                name async for name, _ in app.aget_subgraphs(**option)
            ]

        self.assertEqual(
            asyncio.run(collect(recurse=True)), ["child", "child|sub"]
        )
        self.assertEqual(
            asyncio.run(collect(namespace="child|sub", recurse=True)),
            ["child|sub"],
        )

    def test_compiled_graph_exposes_langgraph_attributes(self) -> None:
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {})
        graph.add_node("b", lambda state: {})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", langgraph_rs.END)
        app = graph.compile()
        self.assertEqual(app.stream_mode, "updates")
        self.assertFalse(app.stream_eager)
        self.assertIsNone(app.config)
        self.assertEqual(
            app.trigger_to_nodes,
            {
                "__start__": ["__start__"],
                "branch:to:a": ["a"],
                "branch:to:b": ["b"],
            },
        )

    def test_schema_introspection_matches_the_declared_state(self) -> None:
        class State(TypedDict, total=False):
            value: int

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", lambda state: {})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", langgraph_rs.END)
        app = graph.compile()
        self.assertEqual(
            app.get_input_jsonschema(),
            {
                "properties": {"value": {"title": "Value", "type": "integer"}},
                "title": "State",
                "type": "object",
            },
        )
        self.assertEqual(
            app.get_output_jsonschema()["properties"]["value"]["type"], "integer"
        )
        self.assertEqual(
            app.get_config_jsonschema(),
            {"properties": {}, "title": "LangGraphConfig", "type": "object"},
        )
        self.assertEqual(app.get_input_schema().__name__, "LangGraphInput")
        self.assertEqual(app.get_output_schema().__name__, "LangGraphOutput")
        self.assertEqual(
            app.output_schema.model_json_schema()["properties"]["value"]["default"],
            None,
        )

        class Input(TypedDict, total=False):
            q: int

        class Output(TypedDict, total=False):
            answer: int

        override = langgraph_rs.StateGraph(
            State, input_schema=Input, output_schema=Output
        )
        override.add_node("a", lambda state: {})
        override.add_edge(langgraph_rs.START, "a")
        override.add_edge("a", langgraph_rs.END)
        override_app = override.compile()
        self.assertEqual(override_app.get_input_jsonschema()["title"], "Input")
        self.assertEqual(override_app.get_output_jsonschema()["title"], "Output")

    def test_schema_introspection_for_dataclass_and_dict_states(self) -> None:
        from dataclasses import dataclass

        @dataclass
        class DataState:
            value: int = 0

        def compile(schema):
            graph = langgraph_rs.StateGraph(schema)
            graph.add_node("a", lambda state: {})
            graph.add_edge(langgraph_rs.START, "a")
            graph.add_edge("a", langgraph_rs.END)
            return graph.compile()

        dataclass_app = compile(DataState)
        self.assertEqual(
            dataclass_app.get_input_jsonschema()["title"], "LangGraphInput"
        )
        self.assertEqual(
            dataclass_app.get_output_jsonschema()["title"], "LangGraphOutput"
        )
        dict_app = compile(dict)
        self.assertEqual(dict_app.get_input_jsonschema()["default"], None)
        self.assertEqual(
            dict_app.get_input_jsonschema()["additionalProperties"], True
        )

    def test_messages_mode_forwards_a_node_message(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langgraph_rs.graph.message import add_messages

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        def node(state):
            return {"messages": [AIMessage(content="hi")]}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        chunks = list(
            graph.compile().stream({"messages": []}, stream_mode="messages")
        )
        self.assertEqual(len(chunks), 1)
        message, metadata = chunks[0]
        self.assertEqual(message.content, "hi")
        self.assertEqual(metadata["langgraph_node"], "n")
        self.assertEqual(metadata["ls_integration"], "langgraph")
        self.assertEqual(metadata["langgraph_step"], 1)
        self.assertEqual(metadata["langgraph_triggers"], ("branch:to:n",))
        self.assertEqual(metadata["langgraph_path"], ("__pregel_pull", "n"))
        self.assertTrue(metadata["langgraph_checkpoint_ns"].startswith("n:"))

    def test_astream_messages_mode_carries_run_metadata(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langgraph_rs.graph.message import add_messages

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        async def node(state):
            return {"messages": [AIMessage(content="hi")]}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        app = graph.compile()

        async def collect():
            return [
                (message, metadata)
                async for message, metadata in app.astream(
                    {"messages": []}, stream_mode="messages"
                )
            ]

        chunks = asyncio.run(collect())
        self.assertEqual(len(chunks), 1)
        message, metadata = chunks[0]
        self.assertEqual(message.content, "hi")
        self.assertEqual(metadata["langgraph_node"], "n")
        self.assertEqual(metadata["langgraph_step"], 1)
        self.assertEqual(metadata["langgraph_triggers"], ("branch:to:n",))
        self.assertTrue(metadata["langgraph_checkpoint_ns"].startswith("n:"))

    def test_messages_metadata_inside_a_subgraph(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langgraph_rs.graph.message import add_messages

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        def node(state):
            return {"messages": [AIMessage(content="hi")]}

        grandchild_graph = langgraph_rs.StateGraph(State)
        grandchild_graph.add_node("deep", node)
        grandchild_graph.add_edge(langgraph_rs.START, "deep")
        grandchild_graph.add_edge("deep", langgraph_rs.END)
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph(State)
        child_graph.add_node("sub", grandchild)
        child_graph.add_edge(langgraph_rs.START, "sub")
        child_graph.add_edge("sub", langgraph_rs.END)
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph(State)
        parent.add_node("child", child)
        parent.add_edge(langgraph_rs.START, "child")
        parent.add_edge("child", langgraph_rs.END)
        app = parent.compile()

        chunks = list(
            app.stream(
                {"messages": []}, stream_mode="messages", subgraphs=True
            )
        )
        self.assertEqual(len(chunks), 1)
        namespace, (message, metadata) = chunks[0]
        self.assertEqual([part.split(":", 1)[0] for part in namespace], ["child", "sub"])
        self.assertEqual(message.content, "hi")
        self.assertEqual(
            metadata["langgraph_checkpoint_ns"].split("|")[0].split(":", 1)[0],
            "child",
        )
        self.assertEqual(
            metadata["checkpoint_ns"].split(":", 1)[0], "child"
        )

    def test_astream_messages_metadata_inside_a_subgraph(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langgraph_rs.graph.message import add_messages

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        def node(state):
            return {"messages": [AIMessage(content="hi")]}

        grandchild_graph = langgraph_rs.StateGraph(State)
        grandchild_graph.add_node("deep", node)
        grandchild_graph.add_edge(langgraph_rs.START, "deep")
        grandchild_graph.add_edge("deep", langgraph_rs.END)
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph(State)
        child_graph.add_node("sub", grandchild)
        child_graph.add_edge(langgraph_rs.START, "sub")
        child_graph.add_edge("sub", langgraph_rs.END)
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph(State)
        parent.add_node("child", child)
        parent.add_edge(langgraph_rs.START, "child")
        parent.add_edge("child", langgraph_rs.END)
        app = parent.compile()

        async def collect():
            return [
                item
                async for item in app.astream(
                    {"messages": []}, stream_mode="messages", subgraphs=True
                )
            ]

        chunks = asyncio.run(collect())
        self.assertEqual(len(chunks), 1)
        namespace, (message, metadata) = chunks[0]
        self.assertEqual(
            [part.split(":", 1)[0] for part in namespace], ["child", "sub"]
        )
        self.assertEqual(message.content, "hi")
        self.assertEqual(
            metadata["langgraph_checkpoint_ns"].split("|")[0].split(":", 1)[0],
            "child",
        )

    def test_messages_mode_in_a_multi_mode_stream(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langgraph_rs.graph.message import add_messages

        class State(TypedDict, total=False):
            messages: Annotated[list, add_messages]

        def node(state):
            return {"messages": [AIMessage(content="hi")]}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("n", node)
        graph.add_edge(langgraph_rs.START, "n")
        graph.add_edge("n", langgraph_rs.END)
        chunks = list(
            graph.compile().stream(
                {"messages": []}, stream_mode=["messages", "updates"]
            )
        )
        modes = [mode for mode, _ in chunks]
        self.assertEqual(modes, ["messages", "updates"])
        message, metadata = chunks[0][1]
        self.assertEqual(message.content, "hi")
        self.assertEqual(metadata["langgraph_node"], "n")
        self.assertEqual(metadata["langgraph_step"], 1)

    def test_update_state_at_a_nested_child_namespace(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("pause", pause)
        grandchild_graph.set_entry_point("pause")
        grandchild_graph.set_finish_point("pause")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("grand", grandchild)
        child_graph.set_entry_point("grand")
        child_graph.set_finish_point("grand")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "nested-update"}}
        app.invoke({"value": 1}, cfg)
        child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
        child_cfg = {
            "configurable": {
                "thread_id": "nested-update",
                "checkpoint_ns": child_snapshot.config["configurable"][
                    "checkpoint_ns"
                ],
            }
        }
        grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
        namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
        self.assertEqual(len(namespace.split("|")), 2)
        target = {
            "configurable": {
                "thread_id": "nested-update",
                "checkpoint_ns": namespace,
            }
        }
        returned = app.update_state(target, {"value": 99}, as_node="pause")
        self.assertEqual(app.get_state(target).values, {"value": 99})
        self.assertEqual(
            len(returned["configurable"]["checkpoint_map"]), 3
        )

    def test_bulk_update_state_at_a_nested_child_namespace(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("pause", pause)
        grandchild_graph.set_entry_point("pause")
        grandchild_graph.set_finish_point("pause")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("grand", grandchild)
        child_graph.set_entry_point("grand")
        child_graph.set_finish_point("grand")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "nested-bulk"}}
        app.invoke({"value": 1}, cfg)
        child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
        child_cfg = {
            "configurable": {
                "thread_id": "nested-bulk",
                "checkpoint_ns": child_snapshot.config["configurable"][
                    "checkpoint_ns"
                ],
            }
        }
        grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
        namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
        target = {
            "configurable": {
                "thread_id": "nested-bulk",
                "checkpoint_ns": namespace,
            }
        }
        returned = app.bulk_update_state(
            target, [[({"value": 99}, "pause", None)]]
        )
        self.assertEqual(app.get_state(target).values, {"value": 99})
        self.assertEqual(len(returned["configurable"]["checkpoint_map"]), 3)

    def test_update_state_by_a_nested_task_id(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        grandchild_graph = langgraph_rs.StateGraph({"value": "last_value"})
        grandchild_graph.add_node("pause", pause)
        grandchild_graph.set_entry_point("pause")
        grandchild_graph.set_finish_point("pause")
        grandchild = grandchild_graph.compile()

        child_graph = langgraph_rs.StateGraph({"value": "last_value"})
        child_graph.add_node("grand", grandchild)
        child_graph.set_entry_point("grand")
        child_graph.set_finish_point("grand")
        child = child_graph.compile()

        parent = langgraph_rs.StateGraph({"value": "last_value"})
        parent.add_node("child", child)
        parent.set_entry_point("child")
        parent.set_finish_point("child")
        app = parent.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "nested-task"}}
        app.invoke({"value": 1}, cfg)
        child_snapshot = app.get_state(cfg, subgraphs=True).tasks[0].state
        child_cfg = {
            "configurable": {
                "thread_id": "nested-task",
                "checkpoint_ns": child_snapshot.config["configurable"][
                    "checkpoint_ns"
                ],
            }
        }
        grand_snapshot = app.get_state(child_cfg, subgraphs=True).tasks[0].state
        namespace = grand_snapshot.config["configurable"]["checkpoint_ns"]
        target = {
            "configurable": {
                "thread_id": "nested-task",
                "checkpoint_ns": namespace,
            }
        }
        task_id = app.get_state(target).tasks[0].id
        returned = app.update_state(target, {"value": 99}, task_id=task_id)
        self.assertEqual(app.get_state(target).values, {"value": 99})
        self.assertEqual(len(returned["configurable"]["checkpoint_map"]), 3)

    def test_update_state_at_a_deeply_nested_namespace(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        saved = langgraph_rs.InMemorySaver()
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("pause", pause)
        graph.set_entry_point("pause")
        graph.set_finish_point("pause")
        compiled = graph.compile()
        for level in range(3, 0, -1):
            wrapper = langgraph_rs.StateGraph({"value": "last_value"})
            wrapper.add_node(f"n{level}", compiled)
            wrapper.set_entry_point(f"n{level}")
            wrapper.set_finish_point(f"n{level}")
            compiled = wrapper.compile(checkpointer=saved if level == 1 else None)

        def deepest_namespace(cfg):
            snapshot = compiled.get_state(cfg, subgraphs=True)
            namespace = ""
            while snapshot.tasks and snapshot.tasks[0].state is not None:
                child = snapshot.tasks[0].state
                namespace = child.config["configurable"]["checkpoint_ns"]
                snapshot = compiled.get_state(
                    {
                        "configurable": {
                            "thread_id": cfg["configurable"]["thread_id"],
                            "checkpoint_ns": namespace,
                        }
                    },
                    subgraphs=True,
                )
            return namespace

        cfg = {"configurable": {"thread_id": "deep-update"}}
        compiled.invoke({"value": 1}, cfg)
        namespace = deepest_namespace(cfg)
        self.assertEqual(len(namespace.split("|")), 3)
        target = {
            "configurable": {
                "thread_id": "deep-update",
                "checkpoint_ns": namespace,
            }
        }
        returned = compiled.update_state(target, {"value": 99}, as_node="pause")
        self.assertEqual(compiled.get_state(target).values, {"value": 99})
        self.assertEqual(len(returned["configurable"]["checkpoint_map"]), 4)

    def test_resume_a_deeply_nested_interrupt(self) -> None:
        def pause(state):
            return {"value": langgraph_rs.interrupt("q")}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("pause", pause)
        graph.set_entry_point("pause")
        graph.set_finish_point("pause")
        compiled = graph.compile()
        for level in range(2, 0, -1):
            wrapper = langgraph_rs.StateGraph({"value": "last_value"})
            wrapper.add_node(f"n{level}", compiled)
            wrapper.set_entry_point(f"n{level}")
            wrapper.set_finish_point(f"n{level}")
            compiled = wrapper.compile(
                checkpointer=langgraph_rs.InMemorySaver() if level == 1 else None
            )

        cfg = {"configurable": {"thread_id": "deep-resume"}}
        paused = compiled.invoke({"value": 1}, cfg)
        self.assertIn("__interrupt__", paused)
        final = compiled.invoke(langgraph_rs.Command(resume=42), cfg)
        self.assertEqual(final, {"value": 42})
        self.assertEqual(len(list(compiled.get_state_history(cfg))), 3)

    def test_astream_events_v3_without_live_delivers_input_values(self) -> None:
        graph = langgraph_rs.StateGraph({"x": "last_value"})
        graph.add_node("n", lambda state: {"x": 1})
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile()

        async def collect():
            run = await app.astream_events({"x": 0}, version="v3", live=False)
            return [event async for event in run]

        events = asyncio.run(collect())
        self.assertEqual(
            [
                (event["method"], event["params"]["data"])
                for event in events
            ],
            [("values", {"x": 0}), ("values", {"x": 1})],
        )

    def test_run_method_signatures_list_langgraph_keywords(self) -> None:
        import inspect

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", lambda state: {"value": 1})
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile()
        expected = [
            "input",
            "config",
            "context",
            "stream_mode",
            "print_mode",
            "output_keys",
            "interrupt_before",
            "interrupt_after",
            "durability",
            "control",
            "version",
            "kwargs",
        ]
        for method in ("invoke", "ainvoke"):
            self.assertEqual(
                list(inspect.signature(getattr(app, method)).parameters),
                expected,
            )
        expected_stream = [
            "input",
            "config",
            "context",
            "stream_mode",
            "print_mode",
            "output_keys",
            "interrupt_before",
            "interrupt_after",
            "durability",
            "control",
            "subgraphs",
            "debug",
            "version",
            "kwargs",
        ]
        for method in ("stream", "astream"):
            self.assertEqual(
                list(inspect.signature(getattr(app, method)).parameters),
                expected_stream,
            )

    def test_closed_sqlite_saver_reports_sqlite3_error(self) -> None:
        import os
        import sqlite3
        import tempfile

        path = os.path.join(tempfile.mkdtemp(), "closed.db")
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", lambda state: {"value": 1})
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        try:
            with langgraph_rs.SqliteSaver.from_conn_string(path) as saver:
                app = graph.compile(checkpointer=saver)
            with self.assertRaises(sqlite3.ProgrammingError) as caught:
                app.invoke(
                    {"value": 0},
                    {"configurable": {"thread_id": "closed-sqlite"}},
                )
            self.assertEqual(
                str(caught.exception), "Cannot operate on a closed database."
            )
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass

    def test_builder_introspection_structures(self) -> None:
        import dataclasses

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_node("b", lambda state: {"value": 2})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", langgraph_rs.END)
        graph.add_conditional_edges("a", lambda state: "b")
        self.assertEqual(sorted(graph.nodes), ["a", "b"])
        self.assertEqual(
            [field.name for field in dataclasses.fields(graph.nodes["a"])],
            [
                "runnable",
                "metadata",
                "input_schema",
                "retry_policy",
                "cache_policy",
                "is_error_handler",
                "error_handler_node",
                "ends",
                "defer",
                "timeout",
                "trace_policy",
            ],
        )
        self.assertEqual(
            graph.edges,
            {
                (langgraph_rs.START, "a"),
                ("a", "b"),
                ("b", langgraph_rs.END),
            },
        )
        self.assertEqual(sorted(graph.branches), ["a"])
        self.assertEqual(list(graph.channels), ["value"])
        self.assertEqual(graph.waiting_edges, set())
        self.assertFalse(graph.compiled)
        graph.compile()
        self.assertTrue(graph.compiled)

    def test_compiled_nodes_and_channels_objects(self) -> None:
        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": 1})
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", langgraph_rs.END)
        app = graph.compile()
        self.assertEqual(list(app.nodes), ["__start__", "a"])
        self.assertTrue(all(type(node).__name__ == "PregelNode" for node in app.nodes.values()))
        self.assertEqual(
            list(app.channels),
            ["value", "__start__", "__pregel_tasks", "branch:to:a"],
        )
        self.assertEqual(
            [type(channel).__name__ for channel in app.channels.values()],
            ["LastValue", "EphemeralValue", "Topic", "EphemeralValue"],
        )
        self.assertTrue(hasattr(app.nodes["a"], "bound"))

    def test_interrupt_is_a_dataclass(self) -> None:
        import dataclasses

        value = langgraph_rs.Interrupt("payload", "int-1")
        self.assertTrue(dataclasses.is_dataclass(value))
        self.assertEqual(
            [field.name for field in dataclasses.fields(value)],
            ["value", "id", "response_schema"],
        )
        self.assertEqual(
            dataclasses.asdict(value),
            {"value": "payload", "id": "int-1", "response_schema": None},
        )

    def test_tool_node_store_overrides_the_run_store(self) -> None:
        from typing import Annotated

        from langchain_core.messages import AIMessage
        from langchain_core.tools import tool

        from langgraph_rs.prebuilt import InjectedStore, ToolNode

        @tool
        def remember(
            value: str, store: Annotated[object, InjectedStore]
        ) -> str:
            """Remember a value in the injected store."""
            store.put(("mem",), "k", {"value": value})
            return "stored"

        node_store = langgraph_rs.InMemoryStore()
        run_store = langgraph_rs.InMemoryStore()
        graph = langgraph_rs.StateGraph({"messages": "messages"})
        graph.add_node("tools", ToolNode([remember], store=node_store))
        graph.add_edge(langgraph_rs.START, "tools")
        graph.add_edge("tools", langgraph_rs.END)
        app = graph.compile(store=run_store)
        message = AIMessage(
            content="",
            tool_calls=[{"name": "remember", "args": {"value": "v"}, "id": "c1"}],
        )
        app.invoke({"messages": [message]})
        self.assertEqual(node_store.get(("mem",), "k").value, {"value": "v"})
        self.assertIsNone(run_store.get(("mem",), "k"))

    def test_compile_store_identity_is_preserved(self) -> None:
        store = langgraph_rs.InMemoryStore()
        seen = {}

        def node(state, runtime, store):
            seen["runtime"] = runtime.store
            seen["parameter"] = store
            return {}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("n", node)
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        app = graph.compile(store=store)
        app.invoke({"value": 1})
        self.assertIs(app.store, store)
        self.assertIs(seen["runtime"], store)
        self.assertIs(seen["parameter"], store)

class FirstBatchParityTest(unittest.TestCase):
    """Stream ordering, functional stream shapes and deferred join scheduling."""

    def test_debug_and_tasks_are_ordered_per_task(self) -> None:
        class State(TypedDict, total=False):
            value: int

        def a(state):
            return {"value": 1}

        def b(state):
            return {"value": 2}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", langgraph_rs.END)
        chunks = list(graph.compile().stream({}, stream_mode=["debug", "tasks"]))
        kinds = [chunk[0] for chunk in chunks]
        self.assertEqual(
            kinds,
            ["tasks", "debug", "tasks", "debug", "tasks", "debug", "tasks", "debug"],
        )
        self.assertEqual(chunks[1][1]["payload"]["triggers"], ("branch:to:a",))

    def test_functional_stream_shapes_and_history(self) -> None:
        @langgraph_rs.task
        def add(a, b):
            return a + b

        @langgraph_rs.entrypoint(checkpointer=langgraph_rs.InMemorySaver())
        def ep(x):
            return add(x, 4).result()

        cfg = {"configurable": {"thread_id": "functional-streams"}}
        self.assertEqual(
            list(ep.stream(3, cfg, stream_mode="updates")),
            [{"add": 7}, {"ep": 7}],
        )
        self.assertEqual(
            list(
                ep.stream(
                    3,
                    {"configurable": {"thread_id": "functional-values"}},
                    stream_mode="values",
                )
            ),
            [7],
        )
        self.assertEqual(
            list(
                ep.stream(3, {"configurable": {"thread_id": "functional-default"}})
            ),
            [{"add": 7}, {"ep": 7}],
        )
        ep.invoke(
            3, {"configurable": {"thread_id": "functional-history"}}
        )
        history = list(
            ep.get_state_history(
                {"configurable": {"thread_id": "functional-history"}}
            )
        )
        self.assertEqual([snapshot.values for snapshot in history], [7, None])
        self.assertEqual(
            [snapshot.metadata["step"] for snapshot in history], [0, -1]
        )
        self.assertEqual(history[1].next, ("ep",))

    def test_functional_resume_does_not_replay_prior_tasks(self) -> None:
        @langgraph_rs.task
        def add(a, b):
            return a + b

        @langgraph_rs.entrypoint(checkpointer=langgraph_rs.InMemorySaver())
        def interrupted(x):
            first = add(x, 4).result()
            answer = langgraph_rs.interrupt({"ask": first})
            return add(answer, 1).result()

        cfg = {"configurable": {"thread_id": "functional-resume"}}
        self.assertEqual(
            list(interrupted.stream(3, cfg, stream_mode="updates"))[0],
            {"add": 7},
        )
        self.assertEqual(
            list(
                interrupted.stream(
                    langgraph_rs.Command(resume=10), cfg, stream_mode="updates"
                )
            ),
            [{"add": 11}, {"interrupted": 11}],
        )

    def test_deferred_join_runs_once_with_a_list_edge(self) -> None:
        class State(TypedDict, total=False):
            value: int
            seen: Annotated[list, op.add]

        def a(state):
            return {"seen": ["a"]}

        def b(state):
            return {"seen": ["b"]}

        def d(state):
            return {"value": 1}

        graph = langgraph_rs.StateGraph(State)
        graph.add_node("a", a)
        graph.add_node("b", b)
        graph.add_node("d", d, defer=True)
        graph.add_edge(langgraph_rs.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge(["a", "b"], "d")
        graph.add_edge("d", langgraph_rs.END)
        app = graph.compile()
        result = app.invoke({})
        self.assertEqual(result["value"], 1)
        self.assertEqual(result["seen"], ["a", "b"])
        self.assertEqual(
            list(app.stream({}, stream_mode="updates"))[-1],
            {"d": {"value": 1}},
        )

class SecondBatchParityTest(unittest.TestCase):
    """Scalar Send payloads and persisted pushed tasks."""

    def test_scalar_send_reaches_the_node(self) -> None:
        def router(state):
            return [langgraph_rs.Send("worker", 5)]

        def worker(state):
            return {"value": state if isinstance(state, int) else -1}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("worker", worker)
        graph.add_conditional_edges(langgraph_rs.START, router, ["worker"])
        graph.add_edge("worker", langgraph_rs.END)
        app = graph.compile()
        self.assertEqual(app.invoke({})["value"], 5)
        chunks = list(app.stream({}, stream_mode="tasks"))
        self.assertEqual(chunks[0]["input"], 5)
        self.assertEqual(chunks[0]["triggers"], ("__pregel_push",))

    def test_scalar_send_is_persisted_for_resume(self) -> None:
        def router(state):
            return [langgraph_rs.Send("worker", 5)]

        def worker(state):
            answer = langgraph_rs.interrupt({"got": state})
            return {"value": answer}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("worker", worker)
        graph.add_conditional_edges(langgraph_rs.START, router, ["worker"])
        graph.add_edge("worker", langgraph_rs.END)
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver())
        cfg = {"configurable": {"thread_id": "scalar-send-resume"}}
        paused = app.invoke({}, cfg)
        self.assertIn("__interrupt__", paused)
        self.assertEqual(paused["__interrupt__"][0].value, {"got": 5})
        self.assertEqual(app.invoke(langgraph_rs.Command(resume=9), cfg)["value"], 9)

class CacheProtocolTest(unittest.TestCase):
    """`InMemoryCache` implements LangGraph's BaseCache protocol and drives the engine cache."""

    def test_cache_protocol_round_trip(self) -> None:
        from langgraph_rs.cache.base import BaseCache

        cache = langgraph_rs.InMemoryCache()
        self.assertIsInstance(cache, BaseCache)
        key = (("scope",), "one")
        cache.set({key: ({"value": 1}, None)})
        self.assertEqual(cache.get([key]), {key: {"value": 1}})
        self.assertEqual(cache.get([(("scope",), "missing")]), {})
        cache.clear([("scope",)])
        self.assertEqual(cache.get([key]), {})

    def test_engine_hits_the_python_cache(self) -> None:
        from langgraph_rs.types import CachePolicy

        calls = []

        def node(state):
            calls.append(1)
            return {"value": state.get("value", 0) + 1}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("node", node, cache_policy=CachePolicy(ttl=60))
        graph.set_entry_point("node")
        graph.set_finish_point("node")
        cache = langgraph_rs.InMemoryCache()
        app = graph.compile(cache=cache)
        self.assertEqual(app.invoke({})["value"], 1)
        self.assertEqual(app.invoke({})["value"], 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(cache), 1)

class AttachCompiledGraphTest(unittest.TestCase):
    """LangGraph's `attach_*` methods recompile the declaration in place."""

    def test_attach_node_and_edges(self) -> None:
        from langgraph_rs.graph.state import StateNodeSpec, _NodeRunnable

        def a(state):
            return {"value": state.get("value", 0) + 1}

        def b(state):
            return {"value": state["value"] + 10}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", a)
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        app = graph.compile()
        app.attach_node("b", StateNodeSpec(runnable=_NodeRunnable("b", b)))
        app.attach_edge("a", "b")
        app.attach_edge("b", langgraph_rs.END)
        self.assertEqual(app.invoke({})["value"], 11)
        self.assertEqual(
            list(app.stream({}, stream_mode="updates"))[-1],
            {"b": {"value": 11}},
        )

    def test_attach_branch(self) -> None:
        import types

        def a(state):
            return {"value": 1}

        def b(state):
            return {"value": 2}

        def c(state):
            return {"value": 3}

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        for name, action in (("a", a), ("b", b), ("c", c)):
            graph.add_node(name, action)
        graph.set_entry_point("a")
        graph.set_finish_point("b")
        graph.set_finish_point("c")
        app = graph.compile()
        app.attach_branch(
            "a",
            "route",
            types.SimpleNamespace(
                path=lambda state: "yes",
                path_map={"yes": "b", "no": "c"},
            ),
        )
        self.assertEqual(app.invoke({})["value"], 2)

class DeltaChannelProtocolTest(unittest.TestCase):
    """`DeltaChannel`'s Python protocol matches LangGraph's channel surface."""

    def test_delta_channel_protocol(self) -> None:
        from langgraph_rs.channels import DeltaChannel

        channel = DeltaChannel(lambda state, writes: state + writes, list)
        self.assertFalse(channel.is_available())
        self.assertTrue(channel.update([[1, 2]]))
        self.assertEqual(channel.get(), [[1, 2]])
        channel.update([[3]])
        self.assertEqual(channel.get(), [[1, 2], [3]])

class DeltaCheckpointReplayTest(unittest.TestCase):
    """Custom savers carry raw delta blobs; reads replay ancestor writes."""

    def test_custom_saver_replays_delta_history(self) -> None:
        import operator

        from langgraph_rs.channels import DeltaChannel

        class Saver:
            def __init__(self):
                self.rows = []

            def put(self, config, checkpoint, metadata, new_versions):
                self.rows.append((checkpoint, dict(metadata)))
                return {
                    "configurable": {
                        "thread_id": config["configurable"]["thread_id"],
                        "checkpoint_ns": "",
                        "checkpoint_id": checkpoint["id"],
                    }
                }

            def put_writes(self, *args, **kwargs):
                return None

            def get_tuple(self, config):
                for checkpoint, metadata in reversed(self.rows):
                    return (
                        {
                            "configurable": {
                                "thread_id": config["configurable"]["thread_id"],
                                "checkpoint_ns": "",
                                "checkpoint_id": checkpoint["id"],
                            }
                        },
                        checkpoint,
                        metadata,
                        None,
                    )
                return None

            def list(self, config, **kwargs):
                for checkpoint, metadata in reversed(self.rows):
                    yield (
                        {
                            "configurable": {
                                "thread_id": config["configurable"]["thread_id"],
                                "checkpoint_ns": "",
                                "checkpoint_id": checkpoint["id"],
                            }
                        },
                        checkpoint,
                        metadata,
                        None,
                    )

        from typing import Annotated, TypedDict

        class Schema(TypedDict):
            items: Annotated[list, DeltaChannel(operator.add, list, snapshot_frequency=2)]

        graph = langgraph_rs.StateGraph(Schema)
        graph.add_node("n", lambda s: {"items": [1]})
        graph.set_entry_point("n")
        graph.set_finish_point("n")
        saver = Saver()
        app = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "delta"}}
        self.assertEqual(app.invoke({"items": []}, config)["items"], [[], [1]])
        self.assertEqual(app.get_state(config).values["items"], [[], [1]])
        self.assertEqual(
            [snapshot.values["items"] for snapshot in app.get_state_history(config)],
            [[[], [1]], [[]], []],
        )
        # Non-snapshot rows omit the channel; the snapshot row uses a marker.
        first_values = saver.rows[0][0]["channel_values"]
        self.assertNotIn("items", first_values)
        last_values = saver.rows[-1][0]["channel_values"]
        self.assertIn("items", last_values)
        self.assertEqual(type(last_values["items"]).__name__, "_DeltaSnapshot")

class SerializerPortTest(unittest.TestCase):
    """Native `InMemorySaver(serde=...)` round-trips through a Python serializer."""

    def test_custom_serializer_roundtrip(self) -> None:
        import json

        calls = {"dumps": 0, "loads": 0}

        class Serde:
            def dumps_typed(self, obj):
                calls["dumps"] += 1
                return ("json", json.dumps(obj).encode())

            def loads_typed(self, typed):
                calls["loads"] += 1
                return json.loads(typed[1])

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": state.get("value", 0) + 1})
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver(serde=Serde()))
        config = {"configurable": {"thread_id": "serde"}}
        self.assertEqual(app.invoke({}, config), {"value": 1})
        self.assertEqual(app.get_state(config).values, {"value": 1})
        self.assertEqual(len(list(app.get_state_history(config))), 3)
        self.assertEqual(app.invoke({}, config), {"value": 2})
        self.assertGreater(calls["dumps"], 0)
        self.assertGreater(calls["loads"], 0)

class SqliteSerializerPortTest(unittest.TestCase):
    """Native `SqliteSaver(serde=...)` round-trips through a Python serializer."""

    def test_custom_serializer_roundtrip(self) -> None:
        import json

        class Serde:
            def dumps_typed(self, obj):
                return ("json", json.dumps(obj).encode())

            def loads_typed(self, typed):
                return json.loads(typed[1])

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": state.get("value", 0) + 1})
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        saver = langgraph_rs.SqliteSaver(":memory:", serde=Serde())
        app = graph.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "sqlite-serde"}}
        self.assertEqual(app.invoke({}, config), {"value": 1})
        self.assertEqual(app.get_state(config).values, {"value": 1})
        self.assertEqual(len(list(app.get_state_history(config))), 3)
        self.assertEqual(app.invoke({}, config), {"value": 2})

class SerdeEventHooksTest(unittest.TestCase):
    """`checkpoint.serde.event_hooks` reports serializer allow-list decisions."""

    def test_blocked_and_allowed_events(self) -> None:
        from langgraph_rs.checkpoint.serde import JsonPlusSerializer
        from langgraph_rs.checkpoint.serde.event_hooks import (
            register_serde_event_listener,
        )

        seen = []
        unregister = register_serde_event_listener(seen.append)

        class Bad:
            pass

        class Good:
            def to_json(self):
                return {"ok": True}

        try:
            with self.assertRaises(TypeError):
                JsonPlusSerializer().dumps(Bad())
            JsonPlusSerializer().dumps(Good())
        finally:
            unregister()

        self.assertEqual(
            [(event["kind"], event["name"]) for event in seen],
            [("msgpack_blocked", "Bad"), ("msgpack_unregistered_allowed", "Good")],
        )
        JsonPlusSerializer().dumps([1])
        self.assertEqual(len(seen), 2)

    def test_listener_failure_is_isolated(self) -> None:
        from langgraph_rs.checkpoint.serde import JsonPlusSerializer
        from langgraph_rs.checkpoint.serde.event_hooks import (
            register_serde_event_listener,
        )

        unregister = register_serde_event_listener(lambda event: 1 / 0)
        try:
            class Bad:
                pass

            with self.assertRaises(TypeError):
                JsonPlusSerializer().dumps(Bad())
        finally:
            unregister()

    def test_default_factory_is_accepted(self) -> None:
        from collections import defaultdict

        from langgraph_rs.checkpoint.memory import InMemorySaver

        self.assertIsNotNone(InMemorySaver(factory=defaultdict))

class FactoryStorageTest(unittest.TestCase):
    """`InMemorySaver(factory=...)` uses the Python container returned by the factory."""

    def test_custom_factory_roundtrip(self) -> None:
        from collections import defaultdict

        created = []

        class Factory(defaultdict):
            def __init__(self, *args):
                super().__init__(*args)
                created.append(self)

        graph = langgraph_rs.StateGraph({"value": "last_value"})
        graph.add_node("a", lambda state: {"value": state.get("value", 0) + 1})
        graph.set_entry_point("a")
        graph.set_finish_point("a")
        app = graph.compile(checkpointer=langgraph_rs.InMemorySaver(factory=Factory))
        config = {"configurable": {"thread_id": "factory"}}
        self.assertEqual(app.invoke({}, config), {"value": 1})
        self.assertEqual(app.get_state(config).values, {"value": 1})
        self.assertEqual(len(list(app.get_state_history(config))), 3)
        self.assertEqual(len(created), 1)
        self.assertIn("factory", created[0])
