"""Dataclass and Pydantic state schemas (LangGraph's object-schema rules)."""

import dataclasses
import unittest
from typing import Annotated, TypedDict

import langgraph_rs as lg


@dataclasses.dataclass
class Counter:
    value: int = 5
    text: str = "default"


@dataclasses.dataclass
class Items:
    items: Annotated[list, lambda left, right: left + right] = dataclasses.field(default_factory=list)


def build(schema, node, *, name="n"):
    graph = lg.StateGraph(schema)
    graph.add_node(name, node)
    graph.add_edge(lg.START, name)
    graph.add_edge(name, lg.END)
    return graph.compile()


class DataclassSchemaTest(unittest.TestCase):
    def test_a_node_receives_an_instance(self):
        seen = []

        def node(state):
            seen.append((type(state).__name__, state))
            return {"value": state.value + 1}

        out = build(Counter, node).invoke(Counter(value=10))
        self.assertEqual(seen, [("Counter", Counter(value=10))])
        self.assertEqual(out, {"value": 11, "text": "default"})

    def test_a_dict_input_only_writes_the_given_fields(self):
        out = build(Counter, lambda state: {"value": state.value + 1}).invoke({"value": 3})
        self.assertEqual(out, {"value": 4})

    def test_missing_fields_use_the_dataclass_defaults(self):
        seen = []

        def node(state):
            seen.append((state.value, state.text))
            return {}

        out = build(Counter, node).invoke({})
        self.assertEqual(seen, [(5, "default")])
        self.assertEqual(out, {})

    def test_a_node_may_return_an_instance(self):
        out = build(Counter, lambda state: Counter(value=99, text="x")).invoke({})
        self.assertEqual(out, {"value": 99, "text": "x"})

    def test_an_instance_returned_by_a_node_is_not_mutated(self):
        instance = Counter(value=1)
        build(Counter, lambda state: instance).invoke({})
        self.assertEqual(instance, Counter(value=1))

    def test_annotated_reducers_work_on_dataclass_fields(self):
        out = build(Items, lambda state: {"items": ["x"]}).invoke({"items": ["seed"]})
        self.assertEqual(out, {"items": ["seed", "x"]})

    def test_post_init_validation_is_kept(self):
        @dataclasses.dataclass
        class NonNegative:
            value: int

            def __post_init__(self):
                if self.value < 0:
                    raise ValueError("negative")

        with self.assertRaises(ValueError):
            build(NonNegative, lambda state: {}).invoke({"value": -1})

    def test_update_state_accepts_an_instance(self):
        graph = lg.StateGraph(Counter)
        graph.add_node("n", lambda state: {"value": state.value + 1})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        app = graph.compile(checkpointer=lg.InMemorySaver())
        config = {"configurable": {"thread_id": "dataclass-update"}}
        app.invoke({}, config)
        app.update_state(config, Counter(value=41))
        self.assertEqual(app.get_state(config).values["value"], 41)

    def test_a_router_receives_an_instance(self):
        seen = []

        graph = lg.StateGraph(Counter)
        graph.add_node("a", lambda state: {"value": state.value + 1})
        graph.add_node("b", lambda state: {"value": state.value + 1})
        graph.add_edge(lg.START, "a")

        def router(state):
            seen.append(type(state).__name__)
            return "b"

        graph.add_conditional_edges("a", router, {"b": "b"})
        graph.add_edge("b", lg.END)
        out = graph.compile().invoke({"value": 0})
        self.assertEqual(seen, ["Counter"])
        self.assertEqual(out, {"value": 2})


class PydanticSchemaTest(unittest.TestCase):
    def setUp(self):
        from pydantic import BaseModel

        class Point(BaseModel):
            value: int = 5
            text: str = "default"

        self.Point = Point

    def test_a_node_receives_a_model(self):
        Point = self.Point
        seen = []

        def node(state):
            seen.append((type(state).__name__, state.value))
            return {"value": state.value + 1}

        out = build(Point, node).invoke(Point(value=7))
        self.assertEqual(seen, [("Point", 7)])
        self.assertEqual(out, {"value": 8, "text": "default"})

    def test_validation_runs_when_the_state_is_built(self):
        from pydantic import BaseModel, ValidationError

        class Strict(BaseModel):
            value: int

        with self.assertRaises(ValidationError):
            build(Strict, lambda state: {}).invoke({"value": "not-an-int"})

    def test_a_model_returned_by_a_node_only_writes_assigned_fields(self):
        Point = self.Point
        out = build(Point, lambda state: Point(value=1)).invoke({"value": 0})
        self.assertEqual(out["value"], 1)


class SchemaAllowListTest(unittest.TestCase):
    def test_input_schema_accepts_a_typed_dict_class(self):
        class State(TypedDict):
            value: int
            other: str

        class Input(TypedDict):
            value: int

        graph = lg.StateGraph(State, input_schema=Input)
        graph.add_node("n", lambda state: {"value": 1, "other": "written"})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        out = graph.compile().invoke({"value": 0, "ignored": True})
        self.assertEqual(out, {"value": 1, "other": "written"})

    def test_output_schema_limits_the_returned_keys(self):
        class State(TypedDict):
            value: int
            other: str

        class Output(TypedDict):
            value: int

        graph = lg.StateGraph(State, output_schema=Output)
        graph.add_node("n", lambda state: {"value": 1, "other": "hidden"})
        graph.add_edge(lg.START, "n")
        graph.add_edge("n", lg.END)
        self.assertEqual(graph.compile().invoke({"value": 0}), {"value": 1})


if __name__ == "__main__":
    unittest.main()