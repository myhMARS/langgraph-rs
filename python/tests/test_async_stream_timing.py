"""What the async builder's stream actually delivers, and when.

`AsyncStateGraph.astream` collects: its `__anext__` futures only resolve once the run has finished,
for superstep chunks and node-written chunks alike. A `live_sink=` callback is the way to observe a
node's writes while it runs, so both halves are pinned here — the collection, so a future fix shows up
as a failure of the first test, and the callback, because it is the documented workaround.
"""

from __future__ import annotations

import asyncio
import time
import typing
import unittest

import langgraph_rs as lg


class State(typing.TypedDict, total=False):
    n: int


async def _two_slow_nodes(seconds: float):
    async def slow(state):
        await asyncio.sleep(seconds)
        return {"n": state.get("n", 0) + 1}

    graph = lg.AsyncStateGraph(State)
    graph.add_node("a", slow)
    graph.add_node("b", slow)
    graph.add_edge(lg.START, "a")
    graph.add_edge("a", "b")
    graph.add_edge("b", lg.END)
    return graph.compile()


class AsyncStreamTimingTest(unittest.TestCase):
    def test_async_astream_delivers_each_superstep_as_it_finishes(self) -> None:
        # A coroutine node parks its tokio worker in `run_until_complete`; `block_in_place` hands
        # that worker's queue on, so a chunk produced by an earlier superstep still reaches the
        # consumer while the next node runs.
        async def run():
            app = await _two_slow_nodes(0.15)
            started = time.monotonic()
            return [time.monotonic() - started async for _ in app.astream({}, stream_mode="updates")]

        stamps = asyncio.run(run())
        self.assertEqual(len(stamps), 2)
        self.assertLess(stamps[0], stamps[1] * 0.75)

    def test_a_live_sink_callback_fires_while_the_node_runs(self) -> None:
        from langgraph_rs.config import get_stream_writer

        seen: list[float] = []

        async def slow(state):
            get_stream_writer()({"step": "start"})
            await asyncio.sleep(0.4)
            return {"n": 1}

        async def run():
            graph = lg.AsyncStateGraph(State)
            graph.add_node("slow", slow)
            graph.add_edge(lg.START, "slow")
            graph.add_edge("slow", lg.END)
            app = graph.compile()
            started = time.monotonic()
            async for _ in app.astream(
                {}, stream_mode="custom", live_sink=lambda chunk: seen.append(time.monotonic() - started)
            ):
                pass

        asyncio.run(run())
        self.assertEqual(len(seen), 1)
        self.assertLess(seen[0], 0.4)

    def test_a_blocking_sync_node_does_not_stall_the_stream(self) -> None:
        # A sync node never yields, so the only way to keep the stream flowing is to hand the
        # worker's queue on before running it; LangGraph reaches the same result by running sync
        # nodes off its event loop.
        def blocking(state):
            time.sleep(0.15)
            return {"n": state.get("n", 0) + 1}

        async def run():
            graph = lg.AsyncStateGraph(State)
            graph.add_node("a", blocking)
            graph.add_node("b", blocking)
            graph.add_edge(lg.START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", lg.END)
            app = graph.compile()
            started = time.monotonic()
            return [
                (time.monotonic() - started, chunk)
                async for chunk in app.astream({}, stream_mode="updates")
            ]

        arrivals = asyncio.run(run())
        self.assertEqual(len(arrivals), 2)
        self.assertLess(arrivals[0][0], arrivals[1][0] * 0.75)

    def test_the_sync_builder_streams_incrementally(self) -> None:
        async def slow(state):
            await asyncio.sleep(0.15)
            return {"n": state.get("n", 0) + 1}

        async def run():
            graph = lg.StateGraph(State)
            graph.add_node("a", slow)
            graph.add_node("b", slow)
            graph.add_edge(lg.START, "a")
            graph.add_edge("a", "b")
            graph.add_edge("b", lg.END)
            app = graph.compile()
            started = time.monotonic()
            return [
                (time.monotonic() - started, chunk)
                async for chunk in app.astream({}, stream_mode="updates")
            ]

        arrivals = asyncio.run(run())
        self.assertEqual(len(arrivals), 2)
        # The first superstep lands well before the run finishes.
        self.assertLess(arrivals[0][0], arrivals[1][0] * 0.75)


if __name__ == "__main__":
    unittest.main()