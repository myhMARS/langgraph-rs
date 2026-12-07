"""Typed values survive a checkpoint, not just the process that wrote them.

LangGraph keeps sets, bytes, datetimes, UUIDs, enum members and dataclass instances through msgpack.
This extension tags them as `{"__langgraph_rs_type__": kind, ...}` inside the JSON checkpoint, so a
new process restores the value instead of a process-local reference. A class defined inside a
function cannot be imported again, so those values keep the reference and its identity.
"""

from __future__ import annotations

import dataclasses
import datetime
import enum
import typing
import unittest
import uuid

import langgraph_rs as lg


class Shade(enum.Enum):
    RED = "red"


@dataclasses.dataclass(frozen=True)
class Spot:
    x: int
    when: datetime.datetime


class State(typing.TypedDict, total=False):
    value: object


def _roundtrip(value):
    graph = lg.StateGraph(State)
    graph.add_node("hold", lambda state: {})
    graph.add_edge(lg.START, "hold")
    graph.add_edge("hold", lg.END)
    app = graph.compile(checkpointer=lg.InMemorySaver())
    config = {"configurable": {"thread_id": f"tagged-{id(value)}"}}
    app.invoke({"value": value}, config=config)
    return app.get_state(config).values["value"]


class TaggedValueTest(unittest.TestCase):
    def test_scalar_types_round_trip(self) -> None:
        stamp = datetime.datetime(2024, 1, 2, 3, 4, 5)
        ident = uuid.UUID("12345678-1234-5678-1234-567812345678")
        for value in ({1, 2}, b"\x00\x01", bytearray(b"\x02"), stamp, ident, Shade.RED):
            self.assertEqual(_roundtrip(value), value, type(value).__name__)

    def test_a_dataclass_round_trips_including_nested_values(self) -> None:
        spot = Spot(x=1, when=datetime.datetime(2024, 5, 6, 7, 8, 9))
        self.assertEqual(_roundtrip(spot), spot)

    def test_the_tag_itself_is_a_plain_json_mapping(self) -> None:
        # The checkpoint stores JSON, so a reader without this extension sees an ordinary object;
        # reading it back through the extension rebuilds the type it names. A user mapping that
        # happens to carry the tag is therefore read as that type.
        stored = {"__langgraph_rs_type__": "set", "items": [1]}
        self.assertEqual(_roundtrip(stored), {1})

    def test_a_local_class_keeps_the_process_local_identity(self) -> None:
        @dataclasses.dataclass
        class Box:
            value: int

        box = Box(1)
        # No import path, so the value keeps the reference: the same object comes back.
        self.assertIs(_roundtrip(box), box)

    def test_an_unknown_object_keeps_the_placeholder(self) -> None:
        marker = object()
        self.assertIs(_roundtrip(marker), marker)

    def test_a_tuple_still_arrives_as_a_list(self) -> None:
        # LangGraph reports a list here too, so the extension matches it rather than tagging.
        self.assertEqual(_roundtrip((1, 2)), [1, 2])


if __name__ == "__main__":
    unittest.main()