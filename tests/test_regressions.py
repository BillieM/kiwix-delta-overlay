"""Offline regression checks for the delta store and its ingestion boundaries."""

import asyncio
import io
import json
import os
import sqlite3
import tempfile
import unittest
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from kiwix_delta import (
    DeltaStore, HttpResponse, LocalDocsDeltaFetcher, OverlayClient,
    WikipediaDeltaFetcher, cli, extract_text_from_html, normalize_path,
)
from kiwix_delta.fetchers import default_http_transport
from kiwix_delta.overlay import format_delta_article
from kiwix_delta.store import matches_library


class StoreCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = DeltaStore(self.root / "delta.db")
        self.addCleanup(self.store.close)

    def put(self, key, library="guides", content="marker", **kwargs):
        return self.store.upsert_document(
            doc_id=key, source_id="test", title=key, path=f"/delta/{library}/{key}",
            library=library, content=content, **kwargs,
        )


class StoreTests(StoreCase):
    def test_concurrent_upserts(self):
        keys = [f"article{i}" for i in range(256)]

        def write(key):
            self.put(key, content="old")
            return self.put(key, content=f"new {key}")[0]

        with ThreadPoolExecutor(4) as pool:
            self.assertEqual(list(pool.map(write, keys)), [True] * len(keys))
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            for table in ("documents", "documents_fts", "sync_state"):
                rows = db.execute(f"SELECT doc_id FROM {table}").fetchall()
                self.assertCountEqual(rows, [(key,) for key in keys])
            rows = db.execute("""
                SELECT d.doc_id, f.content FROM documents d
                JOIN documents_fts f ON f.rowid=d.fts_rowid AND f.doc_id=d.doc_id
                JOIN sync_state s ON s.item_key=d.doc_id AND s.doc_id=d.doc_id
                WHERE s.sha256=d.sha256 AND f.content=d.content AND d.deleted=0
            """).fetchall()
            self.assertCountEqual(rows, [(key, f"new {key}") for key in keys])
        self.assertFalse(self.store.search("old"))

    def test_legacy_fts_mapping_metadata_update_and_delete(self):
        self.put("first", metadata={"version": 1})
        self.put("second")
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            db.execute("UPDATE documents_fts SET rowid=42 WHERE doc_id='first'")
            db.execute("ALTER TABLE documents DROP COLUMN fts_rowid")
        self.store.init_schema()
        changed, doc = self.put("first", metadata={"version": 2})
        self.assertTrue(changed)
        self.assertEqual(doc.metadata, {"version": 2})
        self.assertFalse(self.put("first", metadata={"version": 2})[0])
        self.store.prune(vacuum=True)
        self.put("first", content="updated")
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            self.assertEqual(db.execute("SELECT rowid FROM documents_fts WHERE doc_id='first'").fetchall(), [(42,)])
        self.store.mark_deleted("first")
        self.assertFalse(self.store.search("updated"))
        self.assertEqual([h.doc_id for h in self.store.search("marker")], ["second"])

    def test_unicode_encoded_paths_and_database_errors(self):
        self.put("Café 東京", "wikipedia_en")
        for term in ("Café", "東京"):
            self.assertEqual(self.store.search(term)[0].title, "Café 東京")
        path = "/content/wikipedia_en_all_maxi_2026-08/A/Caf%C3%A9_%E6%9D%B1%E4%BA%AC"
        self.assertEqual(normalize_path(path), "café 東京")
        self.assertEqual(self.store.find_by_title_or_path(path).title, "Café 東京")
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            db.execute("DROP TABLE documents_fts")
        with self.assertRaises(sqlite3.OperationalError):
            self.store.search("Café")

    def test_exact_library_filters_and_inventory(self):
        self.put("old", "guides-old")
        self.put("one")
        self.put("two")
        for key in ("old", "/delta/guides-old/old"):
            self.assertIsNone(self.store.find_by_title_or_path(key, library="guides"))
        for lib in ("guide%", "guide_", "guide"):
            self.assertFalse(self.store.search("marker", library=lib))
        self.assertCountEqual([h.title for h in self.store.search("marker", "guides")], ["one", "two"])
        self.store.mark_deleted("old")
        expected = [{"id": "guides", "name": "guides", "count": 2, "source": "delta"}]
        self.assertEqual(self.store.list_delta_libraries(), expected)
        self.assertEqual(OverlayClient(self.store).list_delta_libraries(), expected)

    def test_domain_groups_and_overlay(self):
        membership = {
            "general": ["wikipedia_en", "wikivoyage_en_all"],
            "repair": ["ifixit_en_all", "engineering.stackexchange"],
            "coding": ["networkengineering.stackexchange", "devdocs_en_python", "developer.mozilla.org"],
            "science": ["physics.stackexchange", "libretexts.org_en_med"],
            "medical": ["mdwiki", "libretexts.org_en_med", "wwwnc.cdc.gov"],
            "survival": ["www.ready.gov", "based.cooking"],
        }
        for library in sorted({lib for group in membership.values() for lib in group}):
            self.put(library, library)
        backend = Mock()
        backend.search_kiwix = AsyncMock(return_value=[])
        overlay = OverlayClient(self.store, backend)
        for group, libs in membership.items():
            with self.subTest(group=group):
                hits = asyncio.run(overlay.search_kiwix("marker", group))
                self.assertCountEqual([h.library for h in hits], libs)
                for lib in libs:
                    self.assertEqual(self.store.find_by_title_or_path(lib, group).library, lib)

    def test_domain_named_aliases_and_overlay_zim_preservation(self):
        positives = [
            ("stackoverflow.com_en_all_2026-08", "stackoverflow"),
            ("stackoverflow.com_en", "stackoverflow"),
            ("physics.stackexchange.com_en_all_2026-08", "physics"),
            ("mechanics.stackexchange.com_en_all_2026-08", "mechanics"),
            ("engineering.stackexchange.com_en_all_2026-08", "engineering"),
            ("www.ready.gov_en_all_2026-08", "ready"),
            ("solar.lowtechmagazine.com_en_all_2026-08", "lowtech"),
        ]
        for book_id, alias in positives:
            with self.subTest(book_id=book_id, alias=alias):
                self.assertTrue(matches_library(book_id, alias))
        negatives = [
            ("networkengineering.stackexchange.com_en_all_2026-08", "engineering"),
            ("stackoverflow-custom", "stackoverflow"),
            ("guides-old", "guides"),
        ]
        for book_id, alias in negatives:
            with self.subTest(book_id=book_id, alias=alias):
                self.assertFalse(matches_library(book_id, alias))

        self.store.upsert_document(
            doc_id="so:1",
            source_id="test",
            title="Python Gil",
            path="/content/stackoverflow.com_en_all_2026-08/questions/1",
            library="stackoverflow",
            content="fresh delta marker",
        )
        backend = Mock()
        backend.search_kiwix = AsyncMock(side_effect=[
            [
                {
                    "library": "stackoverflow.com_en_all_2026-08",
                    "title": "Python Gil",
                    "path": "/content/stackoverflow.com_en_all_2026-08/questions/1",
                    "snippet": "stale zim",
                },
                {
                    "library": "stackoverflow.com_en_all_2026-08",
                    "title": "Asyncio Gather",
                    "path": "/content/stackoverflow.com_en_all_2026-08/questions/2",
                    "snippet": "zim only",
                },
            ],
            [
                {
                    "library": "zimgit-food-preparation_en_2026-08",
                    "title": "Water Filter",
                    "path": "/content/zimgit-food-preparation_en_2026-08/A/Water",
                    "snippet": "zim substring",
                },
            ],
        ])
        overlay = OverlayClient(self.store, backend)
        so_hits = asyncio.run(overlay.search_kiwix("Python", "stackoverflow"))
        self.assertEqual([(h.title, h.origin) for h in so_hits], [("Python Gil", "delta"), ("Asyncio Gather", "zim")])
        sub_hits = asyncio.run(overlay.search_kiwix("Water", "food-prep"))
        self.assertEqual([(h.title, h.origin, h.library) for h in sub_hits], [("Water Filter", "zim", "zimgit-food-preparation_en_2026-08")])

    def test_active_row_with_null_fts_rowid_backfills_and_deletes_cleanly(self):
        self.put("legacy", content="initial marker")
        with closing(sqlite3.connect(self.store.db_path)) as db, db:
            db.execute("DELETE FROM documents_fts WHERE doc_id = 'legacy'")
            db.execute("UPDATE documents SET fts_rowid = NULL WHERE doc_id = 'legacy'")
        self.assertTrue(self.put("legacy", content="first rewrite")[0])
        self.assertTrue(self.put("legacy", content="second rewrite")[0])
        with closing(sqlite3.connect(self.store.db_path)) as db:
            doc_rowid, = db.execute("SELECT fts_rowid FROM documents WHERE doc_id = 'legacy'").fetchone()
            fts_rows = db.execute("SELECT rowid, content FROM documents_fts WHERE doc_id = 'legacy'").fetchall()
        self.assertIsNotNone(doc_rowid)
        self.assertEqual(fts_rows, [(doc_rowid, "second rewrite")])
        self.store.mark_deleted("legacy")
        with closing(sqlite3.connect(self.store.db_path)) as db:
            self.assertEqual(db.execute("SELECT rowid FROM documents_fts WHERE doc_id = 'legacy'").fetchall(), [])

    def test_init_schema_skips_write_lock_on_migrated_db(self):
        self.put("existing", content="ready to read")
        with closing(sqlite3.connect(self.store.db_path, timeout=0.1, isolation_level=None)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            try:
                reader = DeltaStore(self.store.db_path)
                try:
                    self.assertEqual(reader.get("existing").content, "ready to read")
                finally:
                    reader.close()
            finally:
                writer.execute("ROLLBACK")

    def test_nested_sections_and_hard_character_limits(self):
        _, doc = self.put("Guide", content=(
            "## Parent\nintro\n### Child\ntext\n#### Details\ndeep\n### Sibling\nnext\n## Other\n" + "x" * 1000
        ))
        parent = format_delta_article(doc, section="Parent")["content"]
        self.assertIn("deep", parent)
        self.assertIn("next", parent)
        self.assertNotIn("Other", parent)
        child = format_delta_article(doc, section="Child")["content"]
        self.assertIn("deep", child)
        self.assertNotIn("Sibling", child)
        for limit in (0, 1, 17, 50, 500):
            result = format_delta_article(doc, max_chars=limit)
            self.assertTrue(result["truncated"])
            self.assertLessEqual(len(result["content"]), limit)
        self.assertIn("[truncated]", format_delta_article(doc, max_chars=500)["content"])

    def test_tombstone_allows_zim_fallback(self):
        self.put("Guide")
        self.store.mark_deleted("Guide")
        backend = Mock()
        backend.get_kiwix_article = AsyncMock(return_value={"title": "Guide", "content": "snapshot"})
        article = asyncio.run(OverlayClient(self.store, backend).get_kiwix_article("Guide"))
        self.assertEqual((article["origin"], article["content"]), ("zim", "snapshot"))


class WikiTests(StoreCase):
    def setUp(self):
        super().setUp()
        self.transport = Mock()
        self.fetcher = WikipediaDeltaFetcher(self.store, transport=self.transport)

    @staticmethod
    def batch(title="Target", revision=10, missing=False, redirects=()):
        page = {"title": title, "revisions": [{"revid": revision}], "missing": missing}
        query = {"pages": [page], "redirects": [{"from": name, "to": title} for name in redirects]}
        return HttpResponse(200, {}, json.dumps({"query": query}).encode())

    @staticmethod
    def body(revision=10):
        return HttpResponse(200, {"ETag": f'W/"{revision}/abc"'}, b"<p>Article body</p>")

    def test_deleted_redirect_preserves_other_checkpoint(self):
        self.transport.side_effect = [
            self.batch(redirects=["Alias"]), self.body(), self.body(),
            self.batch("Alias", missing=True), self.batch(missing=True),
        ]
        self.fetcher.sync_titles(["Target", "Alias"])
        self.assertEqual(self.fetcher.sync_titles(["Alias"]).deleted, 0)
        self.assertEqual(set(self.store.list_sync_state("wikipedia_en")), {"Target"})
        self.assertEqual(self.store.search("body")[0].title, "Target")
        self.assertEqual(self.fetcher.sync_titles(["Target"]).deleted, 1)
        self.assertFalse(self.store.search("body"))

    def test_rest_404_preserves_other_checkpoint(self):
        self.transport.side_effect = [
            self.batch(redirects=["Alias"]), self.body(), self.body(), HttpResponse(404, {}, b"")
        ]
        self.fetcher.sync_titles(["Target", "Alias"])
        self.fetcher.sync_titles(["Alias"], check_revids=False)
        self.assertEqual(set(self.store.list_sync_state("wikipedia_en")), {"Target"})
        self.assertIsNotNone(self.store.get("wiki:en:Target"))

    def test_mismatched_revision_does_not_advance(self):
        self.transport.side_effect = [
            self.batch(), self.body(), self.batch(revision=11), self.body(),
            self.batch(revision=11), self.body(11),
        ]
        self.fetcher.sync_titles(["Target"])
        self.assertEqual(self.fetcher.sync_titles(["Target"]).errors, 1)
        self.assertEqual(self.store.get_sync_state("wikipedia_en", "Target").revid, "10")
        self.assertEqual(self.fetcher.sync_titles(["Target"]).updated, 1)
        self.assertEqual(self.store.get("wiki:en:Target").revid, "11")

    def test_batch_failure_aborts_cli(self):
        for code in (429, 503, 403):
            with patch("kiwix_delta.fetchers.default_http_transport") as transport, redirect_stdout(io.StringIO()) as out:
                transport.return_value = HttpResponse(code, {"Retry-After": "60"}, b"")
                rc = cli.main(["--db", ":memory:", "sync-wiki", "--titles", "A,B", "--json"])
                self.assertEqual(rc, 1)
                self.assertEqual(transport.call_count, 1)
                result = json.loads(out.getvalue())
                self.assertEqual(result["errors"], 1)
                self.assertIn("Retry-After: 60", result["error_messages"][0])

    def test_language_and_resolved_title(self):
        for lang in ("", "en.example", "en@host", "en/path", "en\n", "EN", "x", "en-123456789"):
            with self.assertRaises(ValueError):
                WikipediaDeltaFetcher(self.store, lang=lang)
        WikipediaDeltaFetcher(self.store, lang="zh-hant")
        for title in ("..", "a/../b", "a/./b", "a\nb", "a\x00b"):
            self.transport.return_value = self.batch(title, redirects=["Alias"])
            self.assertEqual(self.fetcher.sync_titles(["Alias"]).errors, 1)
            self.transport.assert_called_once()
            self.transport.reset_mock()
        self.transport.return_value = self.body()
        self.fetcher.sync_titles(["A/B"], check_revids=False)
        self.assertTrue(self.transport.call_args.args[0].endswith("/A%2FB"))

    def test_skipped_optional_end_tags(self):
        for inner in ("<p>", "<ul><li><li>", "<table><tr><td>", "<tr><th>", "<dl><dt><dd>",
                      "<select><option>", "<div><p>nested</div><p>"):
            _, body = extract_text_from_html(
                f'<div class="navbox">{inner}ignored</div><p>IMPORTANT ARTICLE BODY</p>'
            )
            self.assertEqual(body, "IMPORTANT ARTICLE BODY")


class LocalTests(StoreCase):
    def test_changed_library_and_oversize_lifecycle(self):
        path = self.root / "guide.md"
        path.write_text("marker")
        for library in ("first", "second", "third"):
            if library == "third":
                os.utime(path, (1000, 1000))
            fetcher = LocalDocsDeltaFetcher(self.store, library=library, max_file_bytes=6)
            self.assertEqual(fetcher.sync_directory(self.root).updated, 1)
            hit, = self.store.search("marker")
            self.assertEqual((hit.library, hit.path), (library, f"/delta/{library}/guide.md"))
        path.write_text("é" * 4)
        self.assertEqual(fetcher.sync_directory(self.root).deleted, 1)
        self.assertFalse(self.store.search("marker"))
        path.write_text("marker")
        self.assertEqual(fetcher.sync_directory(self.root).updated, 1)

    def test_growth_after_stat_is_bounded(self):
        path = self.root / "guide.md"
        path.write_text("marker")
        fetcher = LocalDocsDeltaFetcher(self.store, max_file_bytes=8)
        fetcher.sync_directory(self.root)
        path.write_text("changed")
        fdopen = os.fdopen
        reads = []

        def grow(fd, mode):
            path.write_bytes(b"x" * 100)
            stream = fdopen(fd, mode)
            read = stream.read

            def bounded(n):
                reads.append(n)
                return read(n)

            stream.read = bounded
            return stream

        with patch("kiwix_delta.fetchers.os.fdopen", side_effect=grow):
            self.assertEqual(fetcher.sync_directory(self.root).deleted, 1)
        self.assertEqual(reads, [9])
        self.assertFalse(self.store.search("marker"))


class TransportTests(unittest.TestCase):
    def test_http_only(self):
        with patch("urllib.request.build_opener") as build:
            for url in ("file:///tmp/example", "ftp://example.org", "data:text/plain,abc", "https:///missing"):
                with self.assertRaises(ValueError):
                    default_http_transport(url, {}, 1)
            build.assert_not_called()

    def test_success_and_error_response_limits(self):
        size = 10 * 1024 * 1024
        url = "https://example.org/"
        for status in (200, 500):
            with patch("urllib.request.build_opener") as build:
                stream = MagicMock()
                stream.read.return_value = b"a" * (size + 1)
                stream.closed = False
                stream.status = status
                if status == 200:
                    build.return_value.open.return_value.__enter__.return_value = stream
                else:
                    build.return_value.open.side_effect = urllib.error.HTTPError(url, status, "error", {}, stream)
                with self.assertRaisesRegex(ValueError, "exceeds"):
                    default_http_transport(url, {}, 1)
                stream.read.assert_called_once_with(size + 1)

    def test_redirects_are_validated_without_consuming_body(self):
        url = "https://example.org/"
        with patch("urllib.request.build_opener") as build:
            stream = io.BytesIO(b"unused")
            error = urllib.error.HTTPError(url, 302, "redirect", {"Location": "ftp://example.org/"}, stream)
            build.return_value.open.side_effect = error
            with self.assertRaisesRegex(ValueError, "HTTP or HTTPS"):
                default_http_transport(url, {}, 1)
            self.assertTrue(stream.closed)
            build.return_value.open.assert_called_once()
