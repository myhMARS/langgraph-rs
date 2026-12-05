"""`langgraph.channels` channel objects are accepted as a state schema.

LangGraph lets state be declared as a mapping of channel instances; the extension maps those onto
its own channel kinds so names and reduction semantics stay identical to the equivalent TypedDict
form. `NamedBarrierValue` is engine-backed; `NamedBarrierValueAfterFinish` is rejected loudly.
"""

from __future__ import annotations

import operator
import unittest
from typing import Annotated, TypedDict

import langgraph_rs as lg
from langgraph_rs.channels import (
    AnyValue,
    BaseChannel,
    BinaryOperatorAggregate,
    DeltaChannel,
    EphemeralValue,
    LastValue,
    LastValueAfterFinish,
    NamedBarrierValue,
    NamedBarrierValueAfterFinish,
    Topic,
    UntrackedValue,
)


def _run(schema, node, value=None, writes=1):
    graph = lg.StateGraph(schema)
    names = []
    for index in range(writes):
        name = f"n{index}"
        names.append(name)
        graph.add_node(name, node)
    graph.set_entry_point(names[0])
    for left, right in zip(names, names[1:]):
        graph.add_edge(left, right)
    graph.set_finish_point(names[-1])
    payload = {} if value is None else dict(value)
    return graph.compile().invoke(payload)


class ChannelSchemaTest(unittest.TestCase):
    def test_last_value_keeps_the_last_write(self):
        self.assertEqual(_run({"v": LastValue(int)}, lambda s: {"v": 7}, {"v": 1}, writes=2), {"v": 7})

    def test_binary_operator_aggregate_accumulates(self):
        schema = {"total": BinaryOperatorAggregate(int, operator.add)}
        self.assertEqual(_run(schema, lambda s: {"total": 2}, {"total": 1}), {"total": 3})
        self.assertEqual(_run(schema, lambda s: {"total": 2}, None, writes=2), {"total": 4})

    def test_topic_accumulates_as_a_list(self):
        schema = {"log": Topic(str, accumulate=True)}
        self.assertEqual(_run(schema, lambda s: {"log": ["a"]}, {"log": []}), {"log": ["a"]})

    def test_plain_channels_are_accepted(self):
        for channel in (AnyValue(int), LastValueAfterFinish(int), EphemeralValue(int), UntrackedValue(int)):
            schema = {"v": channel}
            self.assertEqual(_run(schema, lambda s: {"v": 5}, {"v": 0}), {"v": 5}, type(channel).__name__)

    def test_delta_channel_reduces(self):
        # LangGraph's `DeltaChannel` reducer receives `(state, list[writes])` once per superstep.
        def reducer(current, writes):
            return list(current or []) + [item for batch in writes for item in batch]

        schema = {"items": DeltaChannel(reducer)}
        self.assertEqual(_run(schema, lambda s: {"items": ["x"]}, {"items": []}), {"items": ["x"]})

    def test_delta_channel_reducer_receives_a_batch(self):
        seen = []

        def reducer(current, writes):
            seen.append((list(current or []), [list(write) for write in writes]))
            return list(current or []) + [item for batch in writes for item in batch]

        schema = {"items": DeltaChannel(reducer)}
        _run(schema, lambda s: {"items": ["x", "y"]})
        self.assertEqual(seen, [([], [["x", "y"]])])

    def test_barrier_after_finish_is_accepted(self):
        graph = lg.StateGraph(
            {
                "gate": NamedBarrierValueAfterFinish(str, {"a"}),
                "v": "last_value",
            }
        )
        graph.add_node("a", lambda state: {"gate": "a", "v": 1})
        graph.add_edge(lg.START, "a")
        graph.add_edge("a", lg.END)
        app = graph.compile()
        self.assertEqual(app.invoke({})["v"], 1)

    def test_named_barrier_channel_opens_and_reports_none(self):
        schema = {"gate": NamedBarrierValue(str, {"a", "b"}), "log": operator.add}
        graph = lg.StateGraph(schema)
        graph.add_node("a", lambda state: {"gate": "a", "log": ["a"]})
        graph.add_node("b", lambda state: {"gate": "b", "log": ["b"]})
        graph.add_node("join", lambda state: {"log": ["join"]})
        graph.add_edge(lg.START, "a")
        graph.add_edge(lg.START, "b")
        graph.add_edge("a", "join")
        graph.add_edge("b", "join")
        graph.add_edge("join", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        cfg = {"configurable": {"thread_id": "barrier"}}
        result = app.invoke({"log": []}, cfg)
        self.assertIsNone(result["gate"])
        self.assertEqual(result["log"], ["a", "b", "join"])
        self.assertIsNone(app.get_state(cfg).values["gate"])

    def test_delta_channel_writes_snapshot_counters(self):
        class DeltaState(TypedDict, total=False):
            items: Annotated[
                list, DeltaChannel(operator.add, snapshot_frequency=2)
            ]

        graph = lg.StateGraph(DeltaState)
        graph.add_node("a", lambda state: {"items": [1]})
        graph.add_node("b", lambda state: {"items": [2]})
        graph.add_node("c", lambda state: {"items": [3]})
        graph.add_node("d", lambda state: {"items": [4]})
        graph.add_edge(lg.START, "a")
        graph.add_edge("a", "b")
        graph.add_edge("b", "c")
        graph.add_edge("c", "d")
        graph.add_edge("d", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        cfg = {"configurable": {"thread_id": "delta-counters"}}
        app.invoke({"items": []}, cfg)
        rows = list(app.get_state_history(cfg))
        counters = [
            row.metadata.get("counters_since_delta_snapshot") for row in rows
        ]
        self.assertEqual(
            counters,
            [
                {"items": [1, 1]},
                None,
                {"items": [1, 1]},
                None,
                {"items": [1, 2]},
                {"items": [0, 1]},
            ],
        )

    def test_channel_attributes_match_langgraph(self):
        self.assertEqual(LastValue(int).typ, int)
        self.assertEqual(Topic(str, accumulate=True).accumulate, True)
        self.assertEqual(EphemeralValue(int).guard, True)
        self.assertIsInstance(BinaryOperatorAggregate(int, operator.add), BaseChannel)
        self.assertEqual(DeltaChannel(lambda a, b: b).snapshot_frequency, 100)


if __name__ == "__main__":
    unittest.main()