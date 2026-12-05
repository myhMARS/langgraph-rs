"""Regression tests for the SQLite connection lifetime."""

from __future__ import annotations

import io
import os
import shutil
import sqlite3
import tempfile
import unittest

import langgraph_rs as lg
from langgraph_rs import SqliteSaver


def build(saver):
    graph = lg.StateGraph({"value": "last_value"})
    graph.add_node("inc", lambda state: {"value": state["value"] + 1})
    graph.add_edge(lg.START, "inc")
    graph.add_edge("inc", lg.END)
    return graph.compile(checkpointer=saver)


class SqliteCloseOnExitTest(unittest.TestCase):
    """LangGraph closes the connection when the `with` block ends; so does this saver."""

    def test_exit_closes_and_releases_the_files(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, "saver.db")
        with SqliteSaver.from_conn_string(path) as saver:
            app = build(saver)
            self.assertEqual(
                app.invoke({"value": 0}, {"configurable": {"thread_id": "t"}}), {"value": 1}
            )
            inside = sorted(os.listdir(directory))
            self.assertIn("saver.db-wal", inside)
        # The WAL is checkpointed and the handle released, so the file can be removed.
        after = sorted(os.listdir(directory))
        self.assertEqual(after, ["saver.db"])
        os.unlink(path)
        with self.assertRaises(sqlite3.ProgrammingError) as caught:
            app.invoke({"value": 0}, {"configurable": {"thread_id": "t2"}})
        self.assertEqual(
            str(caught.exception), "Cannot operate on a closed database."
        )

    def test_explicit_close_is_idempotent(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        saver = SqliteSaver(os.path.join(directory, "saver.db"))
        saver.close()
        saver.close()

    def test_plain_saver_keeps_the_handle(self):
        # Only the `with` block closes; a saver created without one keeps its connection.
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        saver = SqliteSaver(os.path.join(directory, "saver.db"))
        app = build(saver)
        self.assertEqual(
            app.invoke({"value": 0}, {"configurable": {"thread_id": "t"}}), {"value": 1}
        )
        self.assertEqual(
            app.invoke({"value": 0}, {"configurable": {"thread_id": "t"}}), {"value": 1}
        )