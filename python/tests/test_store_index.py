"""Vector-indexed store: `index=` configuration, semantic ranking and `score`.

The ranking cases run on both engines with the same deterministic embedder, so the scores and the
order can be compared directly.
"""

from __future__ import annotations

import unittest

import langgraph_rs as rs

try:
    from langgraph.store.memory import InMemoryStore as LgInMemoryStore

    _LANGGRAPH = True
except Exception:  # pragma: no cover - optional dependency
    _LANGGRAPH = False


def fake_embed(texts):
    """Deterministic 3-dim embedding: length mod 7, count of `a`, count of `b`."""
    return [[len(text) % 7 + 1.0, text.count("a") + 1.0, text.count("b") + 1.0] for text in texts]


class ObjectEmbeddings:
    """LangChain-style embeddings object (separate document/query methods)."""

    def __init__(self):
        self.document_calls = 0
        self.query_calls = 0

    def embed_documents(self, texts):
        self.document_calls += 1
        return fake_embed(texts)

    def embed_query(self, text):
        self.query_calls += 1
        return fake_embed([text])[0]


DOCS = (("d1", "apple pie"), ("d2", "banana bread"), ("d3", "apple sauce"))


def _fill(store):
    for key, text in DOCS:
        store.put(("docs",), key, {"text": text})
    return store


class StoreIndexTest(unittest.TestCase):
    def test_semantic_ranking_and_scores(self):
        store = _fill(rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]}))
        hits = store.search(("docs",), query="apple")
        self.assertEqual([hit.key for hit in hits], ["d3", "d1", "d2"])
        for hit in hits:
            self.assertIsNotNone(hit.score)
        self.assertGreater(hits[0].score, hits[1].score)

    def test_limit_and_offset_apply_after_ranking(self):
        store = _fill(rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]}))
        self.assertEqual(
            [hit.key for hit in store.search(("docs",), query="apple", limit=1)], ["d3"]
        )
        self.assertEqual(
            [hit.key for hit in store.search(("docs",), query="apple", limit=1, offset=1)], ["d1"]
        )

    def test_items_without_vectors_are_appended_unscored(self):
        store = _fill(rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]}))
        store.put(("docs",), "d4", {"text": "cherry"}, index=False)
        hits = store.search(("docs",), query="apple")
        self.assertEqual([hit.key for hit in hits], ["d3", "d1", "d2", "d4"])
        self.assertIsNone(hits[-1].score)

    def test_index_argument_selects_the_fields(self):
        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]})
        store.put(("docs",), "n1", {"text": "apple", "note": "banana"}, index=["note"])
        hits = store.search(("docs",), query="banana")
        self.assertEqual([hit.key for hit in hits], ["n1"])

    def test_embeddings_object_is_used_for_documents_and_queries(self):
        embeddings = ObjectEmbeddings()
        store = rs.InMemoryStore(index={"dims": 3, "embed": embeddings, "fields": ["text"]})
        _fill(store)
        # The extension embeds per `put` (LangGraph batches several puts into one call);
        # what matters is that documents go through `embed_documents`.
        self.assertGreaterEqual(embeddings.document_calls, 1)
        self.assertEqual(embeddings.query_calls, 0)
        store.search(("docs",), query="apple")
        self.assertEqual(embeddings.query_calls, 1)

    def test_whole_value_is_indexed_without_fields(self):
        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed})
        store.put(("docs",), "w1", {"text": "apple"})
        self.assertEqual([hit.key for hit in store.search(("docs",), query="apple")], ["w1"])

    def test_filter_still_applies_to_indexed_search(self):
        store = _fill(rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]}))
        store.put(("docs",), "d4", {"text": "apple juice", "tag": "juice"})
        hits = store.search(("docs",), query="apple", filter={"tag": "juice"})
        self.assertEqual([hit.key for hit in hits], ["d4"])


@unittest.skipUnless(_LANGGRAPH, "langgraph is not installed")
class StoreIndexParityTest(unittest.TestCase):
    def test_ranking_matches_langgraph(self):
        ours = _fill(
            rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]})
        )
        theirs = _fill(
            LgInMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]})
        )
        for case in (
            {"query": "apple"},
            {"query": "apple", "limit": 1},
            {"query": "apple", "limit": 1, "offset": 1},
            {"query": "banana"},
            {},
        ):
            with self.subTest(case=case):
                ours_hits = ours.search(("docs",), **case)
                theirs_hits = theirs.search(("docs",), **case)
                self.assertEqual(
                    [hit.key for hit in ours_hits], [hit.key for hit in theirs_hits]
                )
                for ours_hit, theirs_hit in zip(ours_hits, theirs_hits, strict=True):
                    if theirs_hit.score is None:
                        self.assertIsNone(ours_hit.score)
                    else:
                        self.assertAlmostEqual(ours_hit.score, theirs_hit.score, places=6)


    def test_whole_value_scores_match_langgraph(self):
        ours = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed})
        theirs = LgInMemoryStore(index={"dims": 3, "embed": fake_embed})
        for store in (ours, theirs):
            store.put(("docs",), "a", {"text": "apple"})
            store.put(("docs",), "b", {"text": "banana"})
        ours_hits = ours.search(("docs",), query="apple")
        theirs_hits = theirs.search(("docs",), query="apple")
        self.assertEqual(
            [hit.key for hit in ours_hits], [hit.key for hit in theirs_hits]
        )
        for ours_hit, theirs_hit in zip(ours_hits, theirs_hits, strict=True):
            self.assertAlmostEqual(ours_hit.score, theirs_hit.score, places=6)

    def test_list_field_is_embedded_as_one_json_text(self):
        calls = []

        def embed(texts):
            calls.append(list(texts))
            return fake_embed(texts)

        store = rs.InMemoryStore(index={"dims": 3, "embed": embed, "fields": ["tags"]})
        store.put(("docs",), "a", {"tags": ["apple", "red"]})
        self.assertEqual(calls, [['["apple", "red"]']])

    def test_wildcard_and_multi_field_paths(self):
        calls = []

        def embed(texts):
            calls.append(list(texts))
            return fake_embed(texts)

        store = rs.InMemoryStore(
            index={
                "dims": 3,
                "embed": embed,
                "fields": ["items[*].text", "{title,body}"],
            }
        )
        store.put(
            ("docs",),
            "a",
            {
                "items": [{"text": "apple"}, {"text": "banana"}],
                "title": "red",
                "body": "green fruit",
            },
        )
        self.assertEqual(calls, [["apple", "banana", "red", "green fruit"]])

    def test_filter_operators_and_unsupported_operator(self):
        store = rs.InMemoryStore()
        store.put(("u",), "a", {"age": 5})
        store.put(("u",), "b", {"age": 15})
        self.assertEqual(
            [item.key for item in store.search(("u",), filter={"age": {"$gt": 10}})],
            ["b"],
        )
        self.assertEqual(
            [item.key for item in store.search(("u",), filter={"age": {"$lte": 10}})],
            ["a"],
        )
        with self.assertRaisesRegex(ValueError, r"Unsupported operator: \$in"):
            store.search(("u",), filter={"age": {"$in": [5]}})

    def test_ttl_expires_indexed_items(self):
        import time

        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed}, ttl=0.0005)
        store.put(("docs",), "a", {"text": "apple"})
        time.sleep(0.05)
        self.assertIsNone(store.get(("docs",), "a"))
        self.assertEqual(store.search(("docs",), query="apple"), [])

    def test_default_ttl_applies_to_batch_puts(self):
        import time
        from langgraph_rs.store.base import PutOp

        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed}, ttl=0.0005)
        store.batch([PutOp(("docs",), "a", {"text": "apple"})])
        time.sleep(0.05)
        self.assertEqual(store.search(("docs",), query="apple"), [])

    def test_list_namespaces_match_conditions_and_batch_side_effects(self):
        from langgraph_rs.store.base import (
            GetOp,
            ListNamespacesOp,
            MatchCondition,
            PutOp,
        )

        store = rs.InMemoryStore()
        for namespace in (("a", "x"), ("a", "y"), ("b", "z")):
            store.put(namespace, "k", {"v": 1})
        prefix = store.batch(
            [ListNamespacesOp(match_conditions=(MatchCondition("prefix", ("a",)),))]
        )[0]
        suffix = store.batch(
            [ListNamespacesOp(match_conditions=(MatchCondition("suffix", ("x",)),))]
        )[0]
        self.assertEqual([tuple(item) for item in prefix], [("a", "x"), ("a", "y")])
        self.assertEqual([tuple(item) for item in suffix], [("a", "x")])
        pending = store.batch(
            [PutOp(("new",), "k", {"v": 2}), ListNamespacesOp()]
        )[1]
        self.assertNotIn(("new",), [tuple(item) for item in pending])
        ghost = store.batch([GetOp(("ghost",), "missing"), ListNamespacesOp()])[1]
        self.assertIn(("ghost",), [tuple(item) for item in ghost])



    def test_batch_ignores_putop_ttl_and_search_sees_only_old_items(self):
        from langgraph_rs.store.base import PutOp, SearchOp

        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed})
        store.put(("docs",), "a", {"text": "apple"})
        results = store.batch(
            [
                PutOp(("docs",), "b", {"text": "banana"}, ttl=1.0),
                SearchOp(("docs",), query="banana"),
            ]
        )
        self.assertIsNotNone(store.get(("docs",), "b"))
        self.assertEqual(
            [hit.key for hit in results[1]],
            ["a"],
        )
        self.assertEqual(
            sorted(hit.key for hit in store.search(("docs",))), ["a", "b"]
        )


    def test_batch_putop_with_none_deletes(self):
        from langgraph_rs.store.base import PutOp

        store = rs.InMemoryStore()
        store.put(("u",), "a", {"x": 1})
        store.put(("u",), "b", {"x": 2})
        store.batch([PutOp(("u",), "a", None)])
        self.assertIsNone(store.get(("u",), "a"))
        self.assertEqual(
            sorted(item.key for item in store.search(("u",))), ["b"]
        )


    def test_batch_putop_index_settings(self):
        from langgraph_rs.store.base import PutOp

        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed, "fields": ["text"]})
        store.batch(
            [
                PutOp(("docs",), "a", {"text": "apple"}, index=False),
                PutOp(("docs",), "b", {"text": "apple", "note": "banana"}, index=["note"]),
            ]
        )
        unindexed = {hit.key: hit.score for hit in store.search(("docs",), query="apple")}
        noted = {hit.key: hit.score for hit in store.search(("docs",), query="banana")}
        self.assertIsNone(unindexed["a"])
        self.assertIsNotNone(noted["b"])


    def test_async_vector_search_filter_and_paging(self):
        import asyncio

        store = rs.InMemoryStore(index={"dims": 3, "embed": fake_embed})
        for key, text, kind in (
            ("a", "apple", "fruit"),
            ("b", "apricot", "fruit"),
            ("c", "banana", "fruit"),
            ("d", "apple", "other"),
        ):
            store.put(("docs",), key, {"text": text, "kind": kind})

        async def run():
            return await store.asearch(
                ("docs",), query="apple", filter={"kind": "fruit"}, limit=1
            )

        hits = asyncio.run(run())
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0].value["kind"], "fruit")

if __name__ == "__main__":
    unittest.main()
