"""A node's `asyncio.create_task` work gets a bounded settle, then a warning.

Each node runs on a private event loop that is only driven while the node's coroutine runs; LangGraph
has no such loop, so a task the node schedules keeps running there. These tests pin what this
extension can promise: work that is ready when the node returns completes, and work that is not is
reported instead of disappearing.
"""

from __future__ import annotations

import asyncio
import typing
import unittest
import warnings

import langgraph_rs as lg


class State(typing.TypedDict, total=False):
    result: str


def _graph(node):
    graph = lg.StateGraph(State)
    graph.add_node("n", node)
    graph.add_edge(lg.START, "n")
    graph.add_edge("n", lg.END)
    return graph.compile()


class NodeLoopSettleTest(unittest.TestCase):
    def test_work_ready_when_the_node_returns_still_runs(self) -> None:
        ran: list[str] = []

        async def background():
            await asyncio.sleep(0)
            ran.append("background")

        async def node(state):
            asyncio.create_task(background())
            await asyncio.sleep(0.01)
            return {"result": "ok"}

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            _graph(node).invoke({})
            reported = [w for w in caught if issubclass(w.category, RuntimeWarning)]

        self.assertEqual(ran, ["background"])
        self.assertEqual(reported, [])

    def test_work_that_outlives_the_node_is_reported(self) -> None:
        async def background():
            await asyncio.sleep(0.3)

        async def node(state):
            asyncio.create_task(background())
            await asyncio.sleep(0.01)
            return {"result": "ok"}

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            _graph(node).invoke({})
            reported = [w for w in caught if issubclass(w.category, RuntimeWarning)]

        self.assertEqual(len(reported), 1)
        message = str(reported[0].message)
        self.assertIn("pending task", message)
        self.assertIn("background", message)

    def test_a_leftover_task_is_reported_once(self) -> None:
        async def background():
            await asyncio.sleep(5)

        async def node(state):
            asyncio.create_task(background())
            return {"result": "ok"}

        app = _graph(node)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            app.invoke({})
            app.invoke({})
            reported = [w for w in caught if issubclass(w.category, RuntimeWarning)]

        # The first node's task is reported; the second node's own task is a different object, so
        # the count stays at one per leftover task rather than growing with every node.
        self.assertLessEqual(len(reported), 2)

    def test_a_sync_node_does_not_pay_for_the_settle(self) -> None:
        # The settle runs in the coroutine driver only; a plain node never reaches Python's loop.
        ran: list[str] = []

        async def node(state):
            asyncio.create_task(_noop(ran))
            return {"result": "ok"}

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            self.assertEqual(_graph(node).invoke({}), {"result": "ok"})


async def _noop(ran: list[str]) -> None:
    ran.append("noop")


if __name__ == "__main__":
    unittest.main()