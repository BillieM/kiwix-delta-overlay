import asyncio
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock

from kiwix_delta import DeltaStore, OverlayClient
from kiwix_delta.cli import main


class OfflineOverlay(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "guide ?#%.db"
        self.writer = DeltaStore(self.db)
        self.addCleanup(self.writer.close)
        self.store = DeltaStore(self.db, read_only=True)
        self.addCleanup(self.store.close)
        self.backend = AsyncMock()
        self.overlay = OverlayClient(self.store, self.backend)

    def add(self, key, title="Scope", library="wikipedia_en", **extra):
        return self.writer.upsert_document(
            doc_id=key, source_id="sample", library=library, title=title,
            path=f"/delta/{library}/{key}", content="telescope обзор 星図",
            updated_at="2025-01-01", fetched_at="2025-02-02", **extra)

    def test_missing_and_corrupt_cli_does_not_create_or_initialize(self):
        for name, data in [("missing", None), ("corrupt", b"broken"), ("empty", b"")]:
            path = self.db.parent / name
            if data is not None:
                path.write_bytes(data)
            for cmd in [["stats"], ["search", "term"]]:
                with redirect_stderr(StringIO()) as err:
                    self.assertEqual(main(["--db", str(path), *cmd]), 1)
                self.assertNotIn("Traceback", err.getvalue())
                self.assertEqual(path.read_bytes() if path.exists() else None, data)

    def test_read_only_tracks_committed_changes(self):
        self.assertFalse(self.store.search("telescope"))
        self.add("x")
        with self.assertRaises(sqlite3.OperationalError):
            self.store.mark_deleted("x")
        self.assertEqual(self.store.search("telescope")[0].doc_id, "x")
        self.writer.mark_deleted("x")
        self.assertFalse(self.store.search("telescope"))

    def test_ties_are_independent_of_insertion_order(self):
        for key in "zba":
            self.add(key)
        self.assertEqual([r.doc_id for r in self.store.search("telescope")], list("abz"))
        self.assertEqual(self.store.find_by_title_or_path("Scope").doc_id, "a")
        self.assertEqual(self.store.find_by_title_or_path("/delta/wikipedia_en/b").doc_id, "b")

    def test_unicode_aliases_and_literal_filter(self):
        self.add("z", "Café")
        self.add("x", library="wikipediaXen")
        self.add("y", library="medical")
        for word in ["обзор", "星図", "Café"]:
            self.assertEqual([h.doc_id for h in self.store.search(word, "wiki")], ["z"])
        self.assertEqual(self.store.search("星図", "medical")[0].doc_id, "y")
        self.assertFalse(self.store.search("telescope", "%"))
        self.assertEqual(self.store.find_by_title_or_path("/content/wikipedia_en/A/Caf%C3%A9").doc_id, "z")

    def test_metadata_change_and_corrupt_json(self):
        self.add("x", metadata={"v": 1})
        changed, doc = self.add("x", metadata={"v": 2})
        self.assertTrue(changed)
        self.assertEqual(doc.metadata, {"v": 2})
        self.assertFalse(self.add("x", metadata={"v": 2})[0])
        with self.writer._conn:
            self.writer._conn.execute("UPDATE documents SET metadata_json='{'")
        self.assertEqual(self.store.get("x").metadata, {})

    async def test_full_local_results_do_not_wait_for_backend(self):
        self.add("x")
        for method in [self.overlay.search_kiwix, self.overlay.search_wikipedia]:
            hits = await method("telescope", limit=1)
            self.assertEqual([h.origin for h in hits], ["delta"])
        self.assertFalse(self.backend.mock_calls)

    async def test_duplicate_rows_still_backfill(self):
        self.add("x")
        self.add("y")
        self.backend.search_kiwix.return_value = [dict(title="Extra", library="wiki", path="/content/wiki/Extra")]
        hits = await self.overlay.search_kiwix("telescope", limit=2)
        self.assertEqual([h.title for h in hits], ["Scope", "Extra"])

    async def test_timeout_keeps_local_results_and_cancel_propagates(self):
        self.add("x")
        self.backend.search_wikipedia.side_effect = TimeoutError
        self.assertEqual(len(await self.overlay.search_wikipedia("telescope")), 1)
        self.backend.search_wikipedia.side_effect = asyncio.CancelledError
        with self.assertRaises(asyncio.CancelledError):
            await self.overlay.search_wikipedia("telescope")

    async def test_missing_delta_path_never_sent_to_backend(self):
        self.add("x")
        for method in [self.overlay.get_wikipedia_article, self.overlay.get_kiwix_article]:
            with self.assertRaises(LookupError):
                await method("/delta/wikipedia_en/Scope")
        self.assertFalse(self.backend.mock_calls)

    async def test_broken_index_fallback_and_standalone_error(self):
        self.writer._conn.execute("DROP TABLE documents_fts")
        self.backend.search_kiwix.return_value = [dict(title="Moon", library="wiki", path="/content/wiki/Moon")]
        self.assertEqual((await self.overlay.search_kiwix("moon"))[0].origin, "zim")
        with self.assertRaises(sqlite3.Error):
            await OverlayClient(self.store).search_kiwix("moon")
        self.writer._conn.execute("DROP TABLE documents")
        self.backend.get_kiwix_article.return_value = dict(title="Moon", library="wiki_2025-04")
        self.assertEqual((await self.overlay.get_kiwix_article("Moon"))["fetched_at"], "2025-04")

    def test_inserts_do_not_scan_fts_and_updates_replace(self):
        log = []
        self.writer._conn.set_trace_callback(log.append)
        self.add("x")
        self.assertFalse(any("DELETE FROM documents_fts WHERE" in sql for sql in log))
        self.add("x", title="Changed")
        self.assertEqual(self.store.stats()["fts_indexed"], 1)
        self.assertFalse(self.store.search("Scope"))
        self.assertEqual(self.store.search("Changed")[0].doc_id, "x")

    def test_failed_fts_write_rolls_back_document_and_checkpoint(self):
        self.add("x")
        self.writer._conn.execute("""CREATE TEMP TRIGGER fail_checkpoint BEFORE UPDATE ON sync_state
                                     BEGIN SELECT RAISE(ABORT, 'synthetic interruption'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.add("x", title="Changed")
        self.assertEqual(self.store.get("x").title, "Scope")
        self.assertEqual(self.store.search("Scope")[0].title, "Scope")
        self.assertFalse(self.store.search("Changed"))

    def test_concurrent_upserts(self):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda i: self.add(str(i % 128), title=f"Scope {i}"), range(512)))
        self.assertEqual(self.store.stats()["active_documents"], 128)
        self.assertEqual(self.store.stats()["fts_indexed"], 128)
        for row in self.store.search("Scope", limit=50):
            self.assertEqual(row.title, self.store.get(row.doc_id).title)

    def test_separate_writers_same_id(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        barrier = Barrier(2)
        def write(name):
            with DeltaStore(self.db) as writer:
                barrier.wait(timeout=2)
                writer.upsert_document(doc_id="a", source_id="s", library="local", title=name,
                                       path="/delta/local/a", content="orbit")
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(write, ["One", "Two"]))
        self.assertEqual(self.store.stats()["fts_indexed"], 1)
        self.assertEqual(self.store.search("orbit")[0].title, self.store.get("a").title)

    async def test_strict_delta_budget(self):
        self.writer.upsert_document(doc_id="a", source_id="s", library="local", title="Test",
                                    path="/delta/local/a", content="## Section\n" + "x" * 900)
        article = await self.overlay.get_kiwix_article("Test", max_chars=500)
        self.assertTrue(article["truncated"])
        self.assertLessEqual(len(article["content"]), 500)

    async def test_duplicate_titles_do_not_hide_later_local_matches(self):
        for key in range(55):
            self.add(str(key).zfill(2), title="A")
        self.add("zz", title="B")
        for client in [self.overlay, OverlayClient(self.store)]:
            self.assertEqual([h.title for h in await client.search_kiwix("telescope", limit=2)], ["A", "B"])
        self.assertFalse(self.backend.mock_calls)

    async def test_literal_local_paths_do_not_collapse(self):
        self.add("a%20b.md", title="Alpha", library="notes")
        self.add("a b.md", title="Beta", library="notes")
        hits = await self.overlay.search_kiwix("telescope", limit=2)
        self.assertEqual({h.path for h in hits}, {"/delta/notes/a%20b.md", "/delta/notes/a b.md"})
        self.assertFalse(self.backend.mock_calls)

    def test_custom_library_scope_and_dated_family(self):
        self.add("x", library="private_notes")
        self.add("y", library="wikipedia_enriched")
        self.add("z", library="wikipedia_en_all_maxi_2026-08")
        self.assertFalse(self.store.search("Scope", "notes"))
        self.assertIsNone(self.store.find_by_title_or_path("/content/notes/Scope"))
        self.assertIsNone(self.store.find_by_title_or_path("x", library="notes"))
        self.assertEqual([h.doc_id for h in self.store.search("Scope", "wiki")], ["z"])

    async def test_malformed_row_does_not_displace_good_results(self):
        self.add("a")
        self.add("b")
        self.add("c")
        with self.writer._conn as conn:
            conn.execute("UPDATE documents SET title=x'80' WHERE doc_id='a'")
            conn.execute("UPDATE documents SET content=x'80' WHERE doc_id='b'")
        self.assertEqual((await self.overlay.search_wikipedia("Scope", limit=1))[0].doc_id, "c")
        self.assertEqual((await self.overlay.get_wikipedia_article("Scope"))["doc_id"], "c")

    def test_incomplete_schema_rejected_when_opening_reader(self):
        broken = self.db.parent / "partial.db"
        with sqlite3.connect(broken) as conn:
            conn.execute("CREATE TABLE documents(doc_id, normalized_title)")
            conn.execute("CREATE TABLE documents_fts(doc_id)")
        conn.close()
        with self.assertRaises(sqlite3.Error):
            DeltaStore(broken, read_only=True)

    async def test_partial_page_deadline_drains_slow_backend(self):
        self.add("a")
        cancelled = asyncio.Event()

        async def slow(**kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        self.backend.search_kiwix.side_effect = slow
        bounded = OverlayClient(self.store, self.backend, backfill_timeout=.02)
        hits = await asyncio.wait_for(bounded.search_kiwix("Scope"), 1)
        self.assertEqual(hits[0].title, "Scope")
        self.assertTrue(cancelled.is_set())

    async def test_no_local_hit_preserves_normal_backend_budget(self):
        async def slow(**kwargs):
            await asyncio.sleep(.02)
            return [dict(title="Moon", path="/content/wiki/Moon", library="wiki")]
        self.backend.search_kiwix.side_effect = slow
        bounded = OverlayClient(self.store, self.backend, backfill_timeout=.001)
        self.assertEqual((await bounded.search_kiwix("moon"))[0].origin, "zim")

    def test_library_counts_track_writer(self):
        self.add("b", library="z")
        self.add("a", library="a")
        self.assertEqual(list(self.store.list_libraries().items()), [("a", 1), ("z", 1)])
        self.writer.mark_deleted("a")
        self.assertEqual(self.store.list_libraries(), {"z": 1})

    def test_real_family_boundaries(self):
        for i, (alias, library) in enumerate([
            ("3dprint", "3dprinting.stackexchange.com_en_all_2026-08"),
            ("osm", "openstreetmap_en_all_2026-08"),
            ("wikipedia_fr", "wikipedia_fr_all_maxi_2026-08"),
        ]):
            self.add(str(i), library=library)
            self.assertEqual(self.store.search("Scope", alias)[0].doc_id, str(i))
            self.assertEqual(self.store.find_by_title_or_path("Scope", alias).doc_id, str(i))
        self.assertFalse(self.store.search("Scope", "wikipedia_en"))

    def test_orphan_fts_snippet_cannot_impersonate_reinserted_document(self):
        self.add("lost")
        with self.writer._conn as conn:
            conn.execute("DELETE FROM documents WHERE doc_id='lost'")
        self.writer.upsert_document(doc_id="lost", source_id="sample", library="wikipedia_en",
                                    title="Scope", path="/delta/wikipedia_en/lost", content="planet")
        self.assertFalse(self.store.search("telescope"))
        self.assertEqual(self.store.search("planet")[0].title, "Scope")

    def test_ranking_and_snippets_match_direct_fts_with_filters(self):
        import random
        import re
        rng = random.Random(2048)
        words = ["guide", "orbit", "planet", "moon", "lunar", "nebula", "星図"]
        for i in range(64):
            self.writer.upsert_document(
                doc_id=str(i), source_id="demo", library=["wiki", "manual"][i % 2],
                title=f"Star {i % 8}", path=f"/delta/guide/{i}", summary="comet",
                content=" ".join(rng.choices(words, k=rng.randint(6, 120))),
                updated_at=f"2026-01-0{i % 9 + 1}", fetched_at="2026-01-01",
            )
        self.writer.mark_deleted("3")
        for query in ("orbit", "planet guide", "星図", "comet", "star"):
            match = " ".join(f'"{w}"' for w in query.split())
            for lib in ("wiki", "manual"):
                reference = self.store._conn.execute("""
                    SELECT d.doc_id, bm25(documents_fts, 0, 0, 10, 3, 1) AS score,
                           snippet(documents_fts, 4, '[', ']', '...', 24) AS excerpt
                    FROM documents_fts JOIN documents d ON d.doc_id = documents_fts.doc_id
                    WHERE documents_fts MATCH ? AND d.deleted = 0 AND d.library = ?
                    ORDER BY score, d.updated_at DESC, d.doc_id
                """, (match, lib)).fetchall()
                for limit in (1, 8, 25):
                    with self.subTest(query=query, library=lib, limit=limit):
                        hits = self.store.search(query, library=lib, limit=limit)
                        self.assertEqual(
                            [(h.doc_id, h.score, h.snippet) for h in hits],
                            [(r[0], -r[1], re.sub(r"\s+", " ", r[2].strip())) for r in reference[:limit]],
                        )

    def test_legacy_writer_reused_a_rowid_owned_by_another_document(self):
        for action in ("rewrite", "delete"):
            with self.subTest(action=action), DeltaStore(":memory:") as store:
                def save(key, text):
                    store.upsert_document(doc_id=key, source_id="s", library="notes",
                                          title=key, path=f"/delta/notes/{key}", content=text)

                save("a", "old")
                save("b", "keep")
                # Model a legacy delete and reinsert with swapped FTS IDs.
                with store._conn as db:
                    db.execute("UPDATE documents_fts SET rowid = rowid + 10")
                    db.execute("UPDATE documents_fts SET rowid = 13 - rowid")
                if action == "rewrite":
                    save("a", "new")
                    self.assertEqual([r.doc_id for r in store.search("new")], ["a"])
                else:
                    store.mark_deleted("a")
                self.assertFalse(store.search("old"))
                self.assertEqual([r.doc_id for r in store.search("keep")], ["b"])
                self.assertEqual(store.stats()["fts_indexed"], 2 if action == "rewrite" else 1)

    def test_filter_does_not_confuse_group_and_exact_families(self):
        self.add("a", library="physics.stackexchange.com_en_all_2026-08")
        self.add("b", library="private_notes")
        for selector in ["physics", "science", "physics", "science"]:
            self.assertEqual([h.doc_id for h in self.store.search("Scope", selector)], ["a"])
            self.assertFalse(self.store.search("Scope", "notes"))
