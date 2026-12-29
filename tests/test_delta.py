"""Unit tests for kiwix-delta store, fetchers, overlay, CLI, and FTS5 latency."""

from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path

# Allow running directly via `python3 -m unittest discover -s tests` without install.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from kiwix_delta import (
    DeltaStore,
    HttpResponse,
    LocalDocsDeltaFetcher,
    OverlayClient,
    WikipediaDeltaFetcher,
    cli,
)
from kiwix_delta.overlay import merge_search_results


@dataclass(frozen=True)
class FakeZimSearchResult:
    """Matches `kiwix_mcp.client.SearchResult` fields verbatim."""

    title: str
    path: str
    snippet: str
    library: str = ""


class FakeKiwixClient:
    """Duck-typed stand-in for `kiwix_mcp.client.KiwixClient`."""

    def __init__(
        self,
        search_hits: list[FakeZimSearchResult],
        articles: dict[str, dict[str, object]] | None = None,
    ) -> None:
        self._search_hits = list(search_hits)
        self._articles = dict(articles or {})
        self.article_calls: list[str] = []

    async def search_kiwix(self, query: str, library: str = "all", limit: int = 8) -> list[FakeZimSearchResult]:
        return self._search_hits[:limit]

    async def get_kiwix_article(
        self,
        title_or_path: str,
        library: str | None = None,
        section: str | None = None,
        max_chars: int = 12000,
    ) -> dict[str, object]:
        self.article_calls.append(title_or_path)
        if title_or_path in self._articles:
            return dict(self._articles[title_or_path])
        raise LookupError(f"Not in fake ZIM: {title_or_path}")


class TestLocalDocsDeltaSync(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "delta.db"
        self.docs_dir = self.root / "guides"
        self.docs_dir.mkdir()
        self.store = DeltaStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_initial_sync_skip_edit_and_tombstone_lifecycle(self) -> None:
        f1 = self.docs_dir / "opening.md"
        f2 = self.docs_dir / "library-card.md"
        f3 = self.docs_dir / "gardening.md"
        f1.write_text("# Opening Hours\n\nOpen at eight on weekdays.\n", encoding="utf-8")
        f2.write_text("# Library Card Renewal\n\nCheck opening hours.\n", encoding="utf-8")
        f3.write_text("# Gardening Checklist\n\nInspect garden soil and water herbs.\n", encoding="utf-8")

        fetcher = LocalDocsDeltaFetcher(self.store, library="notebook", source_id="local:guides")

        # 1) Initial sync indexes all 3 files
        s1 = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s1.checked, s1.updated, s1.skipped, s1.deleted, s1.errors), (3, 3, 0, 0, 0))
        self.assertEqual(self.store.stats()["active_documents"], 3)

        # 2) Immediate second sync skips 100% of unchanged files
        s2 = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s2.checked, s2.updated, s2.skipped, s2.deleted, s2.errors), (3, 0, 3, 0, 0))

        # 3) Touching mtime without content change still skips via sha256 check
        os.utime(f2, None)
        st_prev = f2.stat()
        os.utime(f2, ns=(st_prev.st_atime_ns, st_prev.st_mtime_ns + 5_000_000_000))
        s_touch = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s_touch.checked, s_touch.updated, s_touch.skipped, s_touch.deleted), (3, 0, 3, 0))

        # 4) Editing a single file updates ONLY that document
        f2.write_text(
            "# Library Card Renewal\n\nCheck opening hours and current application fees.\n",
            encoding="utf-8",
        )
        s3 = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s3.checked, s3.updated, s3.skipped, s3.deleted), (3, 1, 2, 0))

        hits = self.store.search("current application fees", library="notebook")
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0].title, "Library Card Renewal")
        self.assertEqual(hits[0].source, "delta")

        # 5) Deleting a file creates a tombstone and immediately removes it from FTS5 search
        f3.unlink()
        s4 = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s4.checked, s4.updated, s4.skipped, s4.deleted), (2, 0, 2, 1))
        self.assertEqual(self.store.search("garden soil"), [])

        stats = self.store.stats()
        self.assertEqual(stats["active_documents"], 2)
        self.assertEqual(stats["tombstones"], 1)
        self.assertEqual(stats["fts_indexed"], 2)

        tomb = self.store.get("local:guides:gardening.md", include_deleted=True)
        self.assertIsNotNone(tomb)
        assert tomb is not None
        self.assertTrue(tomb.deleted)
        self.assertIsNotNone(tomb.deleted_at)
        self.assertIsNone(self.store.get("local:guides:gardening.md", include_deleted=False))

        # 6) Re-creating a previously tombstoned file resurrects it cleanly
        f3.write_text("# Gardening Checklist\n\nUpdated garden soil procedure for 2026.\n", encoding="utf-8")
        s5 = fetcher.sync_directory(self.docs_dir)
        self.assertEqual((s5.checked, s5.updated, s5.skipped, s5.deleted), (3, 1, 2, 0))
        self.assertEqual(len(self.store.search("garden soil")), 1)
        self.assertEqual(self.store.stats()["tombstones"], 0)

        # 7) Delete again and prune
        f3.unlink()
        fetcher.sync_directory(self.docs_dir)
        pruned = self.store.prune(older_than_days=0)
        self.assertEqual(pruned["purged_tombstones"], 1)
        self.assertEqual(self.store.stats()["tombstones"], 0)


class TestWikipediaDeltaFetcher(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "delta.db"
        self.store = DeltaStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_revid_skip_etag_304_update_and_rss(self) -> None:
        rev_state = {
            "Python (programming language)": {
                "revid": 1001,
                "timestamp": "2026-12-20T10:00:00Z",
                "etag": 'W/"1001/aaa"',
                "last_modified": "Sun, 20 Dec 2026 10:00:00 GMT",
                "html": "<html><head><title>Python (programming language) - Wikipedia</title></head>"
                "<body><h1>Python (programming language)</h1><p>Python 3.15 introduces JIT improvements.</p>"
                "<h2>History</h2><p>Created by Guido van Rossum.</p></body></html>",
            },
            "OpenSCAD": {
                "revid": 2001,
                "timestamp": "2026-12-21T12:00:00Z",
                "etag": 'W/"2001/bbb"',
                "last_modified": "Mon, 21 Dec 2026 12:00:00 GMT",
                "html": "<html><body><h1>OpenSCAD</h1><p>Script-based 3D CAD solid modeler.</p></body></html>",
            },
        }
        requests_log: list[tuple[str, dict[str, str]]] = []

        def mock_transport(url: str, headers: dict[str, str], _timeout: float) -> HttpResponse:
            requests_log.append((url, dict(headers)))
            if "/w/api.php" in url:
                pages = []
                for title, meta in rev_state.items():
                    if meta.get("missing"):
                        pages.append({"title": title, "missing": True})
                    else:
                        pages.append(
                            {
                                "title": title,
                                "revisions": [{"revid": meta["revid"], "timestamp": meta["timestamp"]}],
                            }
                        )
                return HttpResponse(200, {"Content-Type": "application/json"}, json.dumps({"query": {"pages": pages}}).encode(), url)

            if url.endswith("/rss.xml"):
                rss = (
                    '<?xml version="1.0"?><rss version="2.0"><channel>'
                    "<item><title>OpenSCAD</title></item>"
                    "</channel></rss>"
                )
                return HttpResponse(200, {"Content-Type": "application/rss+xml"}, rss.encode(), url)

            for title, meta in rev_state.items():
                slug = title.replace(" ", "_")
                if url.endswith(slug) or url.endswith(slug.replace("(", "%28").replace(")", "%29")):
                    if headers.get("If-None-Match") == meta["etag"]:
                        return HttpResponse(304, {"ETag": meta["etag"]}, b"", url)
                    return HttpResponse(
                        200,
                        {
                            "Content-Type": "text/html; charset=utf-8",
                            "ETag": str(meta["etag"]),
                            "Last-Modified": str(meta["last_modified"]),
                        },
                        str(meta["html"]).encode("utf-8"),
                        url,
                    )
            return HttpResponse(404, {}, b"Not Found", url)

        fetcher = WikipediaDeltaFetcher(self.store, transport=mock_transport)

        # 1) Initial sync fetches both pages
        s1 = fetcher.sync_titles(["Python (programming language)", "OpenSCAD"])
        self.assertEqual((s1.checked, s1.updated, s1.skipped, s1.errors), (2, 2, 0, 0))
        rest_calls_1 = [u for u, _ in requests_log if "/api/rest_v1/" in u]
        self.assertEqual(len(rest_calls_1), 2)

        # 2) Second sync with unchanged revids makes ZERO REST body requests!
        requests_log.clear()
        s2 = fetcher.sync_titles(["Python (programming language)", "OpenSCAD"], check_revids=True)
        self.assertEqual((s2.checked, s2.updated, s2.skipped, s2.errors), (2, 0, 2, 0))
        rest_calls_2 = [u for u, _ in requests_log if "/api/rest_v1/" in u]
        self.assertEqual(len(rest_calls_2), 0)

        # 3) Direct REST sync without revid pre-check sends If-None-Match / If-Modified-Since and skips on 304
        requests_log.clear()
        s3 = fetcher.sync_titles(["Python (programming language)"], check_revids=False)
        self.assertEqual((s3.checked, s3.updated, s3.skipped, s3.errors), (1, 0, 1, 0))
        self.assertEqual(len(requests_log), 1)
        self.assertEqual(requests_log[0][1].get("If-None-Match"), 'W/"1001/aaa"')
        self.assertEqual(requests_log[0][1].get("If-Modified-Since"), "Sun, 20 Dec 2026 10:00:00 GMT")

        # 4) Updating only OpenSCAD's revid fetches ONLY OpenSCAD
        rev_state["OpenSCAD"]["revid"] = 2002
        rev_state["OpenSCAD"]["etag"] = 'W/"2002/ccc"'
        rev_state["OpenSCAD"]["html"] = (
            "<html><body><h1>OpenSCAD</h1><p>Script-based 3D CAD solid modeler with Manifold backend.</p></body></html>"
        )
        requests_log.clear()
        s4 = fetcher.sync_titles(["Python (programming language)", "OpenSCAD"], check_revids=True)
        self.assertEqual((s4.checked, s4.updated, s4.skipped, s4.errors), (2, 1, 1, 0))
        rest_calls_4 = [u for u, _ in requests_log if "/api/rest_v1/" in u]
        self.assertEqual(len(rest_calls_4), 1)
        self.assertIn("OpenSCAD", rest_calls_4[0])

        hits = self.store.search("Manifold backend", library="wikipedia")
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0].revid, "2002")

        # 5) RSS feed sync discovers OpenSCAD and skips since revid 2002 is already stored
        s_rss = fetcher.sync_rss_feed("https://en.wikipedia.org/rss.xml")
        self.assertEqual((s_rss.checked, s_rss.updated, s_rss.skipped), (1, 0, 1))


class TestOverlayMergeAndArticleLookup(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = DeltaStore(Path(self._tmp.name) / "delta.db")
        self.store.upsert_document(
            doc_id="wiki:en:Python_(programming_language)",
            source_id="wikipedia_en",
            library="wikipedia_en",
            title="Python (programming language)",
            path="/delta/wikipedia_en/Python_(programming_language)",
            content="Python 3.15 fresh delta lead.\n\n## Typing\n\nUpdated typing notes in 2026.",
            summary="Python 3.15 fresh delta lead.",
            url="https://en.wikipedia.org/wiki/Python_(programming_language)",
            revid="999999",
            updated_at="2026-12-24T12:00:00Z",
            fetched_at="2026-12-24T12:05:00Z",
        )
        self.store.upsert_document(
            doc_id="local:guides:python-env.md",
            source_id="local:guides",
            library="notebook",
            title="Python Local Tooling",
            path="/delta/notebook/python-env.md",
            content="Use Python 3.15 stdlib for kiwix-delta.",
            summary="Use Python 3.15 stdlib for kiwix-delta.",
            url="file:///guides/python-env.md",
            revid="abc123",
            updated_at="2026-12-24T11:00:00Z",
            fetched_at="2026-12-24T11:05:00Z",
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_overlay_merge_ordering_dedupe_and_origin_stamping(self) -> None:
        zim_hits = [
            FakeZimSearchResult(
                title="Python (programming language)",
                path="/content/wikipedia_en_all_maxi_2026-08/Python_(programming_language)",
                snippet="Older August 2026 ZIM snapshot.",
                library="wikipedia_en_all_maxi_2026-08",
            ),
            FakeZimSearchResult(
                title="Python Software Foundation",
                path="/content/wikipedia_en_all_maxi_2026-08/Python_Software_Foundation",
                snippet="Non-profit organization supporting Python.",
                library="wikipedia_en_all_maxi_2026-08",
            ),
        ]
        fake_kiwix = FakeKiwixClient(
            search_hits=zim_hits,
            articles={
                "/content/wikipedia_en_all_maxi_2026-08/Python_Software_Foundation": {
                    "title": "Python Software Foundation",
                    "library": "wikipedia_en_all_maxi_2026-08",
                    "path": "/content/wikipedia_en_all_maxi_2026-08/Python_Software_Foundation",
                    "url": "http://127.0.0.1:8080/content/wikipedia_en_all_maxi_2026-08/Python_Software_Foundation",
                    "section": None,
                    "truncated": False,
                    "available_sections": [],
                    "content": "# Python Software Foundation\n\nStatic ZIM body.",
                }
            },
        )
        overlay = OverlayClient(self.store, fake_kiwix)

        merged = asyncio.run(overlay.search_kiwix("Python", library="all", limit=8))
        # Expect 2 delta hits first, then 1 non-duplicate ZIM hit (duplicate Python article deduped!)
        self.assertEqual(len(merged), 3)
        self.assertEqual([h.origin for h in merged], ["delta", "delta", "zim"])
        by_title = {h.title: h for h in merged}
        self.assertEqual(by_title["Python (programming language)"].origin, "delta")
        self.assertEqual(by_title["Python (programming language)"].fetched_at, "2026-12-24T12:05:00Z")
        self.assertEqual(by_title["Python Local Tooling"].fetched_at, "2026-12-24T11:05:00Z")
        self.assertEqual(merged[2].title, "Python Software Foundation")
        self.assertEqual(merged[2].fetched_at, "2026-08")

        # Verify delta-first article lookup & section filtering (does NOT hit fake ZIM)
        delta_art = asyncio.run(overlay.get_kiwix_article("Python (programming language)", section="Typing"))
        self.assertEqual(delta_art["origin"], "delta")
        self.assertEqual(delta_art["revid"], "999999")
        self.assertIn("Updated typing notes in 2026", str(delta_art["content"]))
        self.assertEqual(fake_kiwix.article_calls, [])

        # Verify ZIM fallback when not present in delta store
        zim_art = asyncio.run(
            overlay.get_kiwix_article("/content/wikipedia_en_all_maxi_2026-08/Python_Software_Foundation")
        )
        self.assertEqual(zim_art["origin"], "zim")
        self.assertEqual(zim_art["fetched_at"], "2026-08")
        self.assertEqual(len(fake_kiwix.article_calls), 1)

    def test_merge_dedupes_by_path_even_with_A_namespace(self) -> None:
        delta_hits = self.store.search("Python", library="wikipedia")
        zim_hits = [
            FakeZimSearchResult(
                title="Python (programming language)",
                path="/content/wikipedia_en_all_maxi_2026-08/A/Python_(programming_language)",
                snippet="Legacy A/ namespace ZIM path",
                library="wikipedia_en_all_maxi_2026-08",
            )
        ]
        merged = merge_search_results(delta_hits, zim_hits, limit=5)
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0].origin, "delta")

    def test_search_wikipedia_and_library_isolation(self) -> None:
        zim_hits = [
            FakeZimSearchResult(
                title="Python (programming language)",
                path="/content/wikipedia_en_all_maxi_2026-08/Python_(programming_language)",
                snippet="Older August 2026 ZIM snapshot.",
                library="wikipedia_en_all_maxi_2026-08",
            ),
            FakeZimSearchResult(
                title="Guido van Rossum",
                path="/content/wikipedia_en_all_maxi_2026-08/Guido_van_Rossum",
                snippet="Creator of Python.",
                library="wikipedia_en_all_maxi_2026-08",
            ),
        ]
        fake_kiwix = FakeKiwixClient(search_hits=zim_hits)
        overlay = OverlayClient(self.store, fake_kiwix)

        # search_wikipedia only pulls wikipedia_en delta docs (not notebook) ahead of ZIM
        wiki_hits = asyncio.run(overlay.search_wikipedia("Python", limit=8))
        self.assertEqual([h.title for h in wiki_hits], ["Python (programming language)", "Guido van Rossum"])
        self.assertEqual([h.origin for h in wiki_hits], ["delta", "zim"])

        # ZIM-dated library name still resolves to wikipedia_en delta store
        dated_hits = self.store.search("Python", library="wikipedia_en_all_maxi_2026-08")
        self.assertEqual(len(dated_hits), 1)
        self.assertEqual(dated_hits[0].title, "Python (programming language)")

        # Explicit non-matching library does NOT leak wikipedia_en delta doc
        self.assertIsNone(self.store.find_by_title_or_path("Python (programming language)", library="ifixit"))
        self.assertIsNone(
            self.store.find_by_title_or_path("/content/ifixit_en_all_2026-08/Python_(programming_language)")
        )


class TestFTS5QueryLatency(unittest.TestCase):
    def test_fts5_search_under_10ms_on_multi_doc_index(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = DeltaStore(Path(tmp) / "bench.db")
            try:
                topics = ["networking", "storage", "openscad", "medical", "containers", "security", "kernel", "dns"]
                for i in range(250):
                    topic = topics[i % len(topics)]
                    body = (
                        f"Document {i} covers {topic} operations on sample-service and test machine. "
                        f"Checklist item {i}: verify sample reverse proxy, domain resolver, garden soil, "
                        f"and offline Kiwix ZIM archive integrity. "
                    ) * 8
                    if i == 137:
                        body += "\n\nSample word: indexmarker137 verified via index search."
                    store.upsert_document(
                        doc_id=f"bench:doc:{i}",
                        source_id="bench",
                        library="wikipedia_en" if i % 2 == 0 else "notebook",
                        title=f"Operational Guide {i} ({topic})",
                        path=f"/delta/bench/doc-{i}",
                        content=body,
                        summary=f"Summary for {topic} doc {i}.",
                    )

                # Warm query plan once, then measure 20 realistic queries
                _ = store.search("sample domain", limit=8)
                queries = [
                    "indexmarker137",
                    "sample reverse proxy",
                    "openscad test machine",
                    "garden soil archive",
                    "sample-service dns",
                ]
                elapsed_ms: list[float] = []
                for q in queries * 4:
                    t0 = time.perf_counter()
                    hits = store.search(q, limit=8)
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    elapsed_ms.append(dt_ms)
                    self.assertGreater(len(hits), 0)

                median_ms = sorted(elapsed_ms)[len(elapsed_ms) // 2]
                max_ms = max(elapsed_ms)
                self.assertLess(
                    median_ms,
                    10.0,
                    f"Expected median FTS5 query latency < 10 ms, got median={median_ms:.2f} ms (max={max_ms:.2f} ms)",
                )
            finally:
                store.close()


class TestCLI(unittest.TestCase):
    def test_duplicate_sources_rejected_before_sync(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for subdir in ("a/docs", "b/docs"):
                (root / subdir).mkdir(parents=True)
            for paths in [
                [str(root / "a/docs"), str(root / "b/docs")],
                [str(root / "a"), str(root / "b"), "--source", "duplicate"],
            ]:
                with redirect_stderr(io.StringIO()) as output:
                    rc = cli.main(["--db", str(root / "demo.db"), "sync-local", *paths])
                self.assertEqual(rc, 2)
                self.assertIn("unique source", output.getvalue())
                self.assertFalse((root / "demo.db").exists())

    def test_cli_end_to_end_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / "cli.db"
            docs = root / "notes"
            docs.mkdir()
            (docs / "a.md").write_text("# Alpha Note\n\nKiwix delta overlay test note.\n", encoding="utf-8")
            (docs / "b.md").write_text("# Beta Note\n\nSecondary notebook checklist.\n", encoding="utf-8")

            def run_cli(*argv: str) -> tuple[int, str]:
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = cli.main(["--db", str(db), *argv])
                return rc, buf.getvalue()

            rc, out = run_cli("init", "--json")
            self.assertEqual(rc, 0)
            self.assertIn("db_path", json.loads(out))

            rc, out = run_cli("sync-local", str(docs), "--library", "notes", "--json")
            self.assertEqual(rc, 0)
            res1 = json.loads(out)
            self.assertEqual((res1["updated"], res1["skipped"]), (2, 0))

            rc, out = run_cli("sync-local", str(docs), "--library", "notes", "--json")
            self.assertEqual(rc, 0)
            res2 = json.loads(out)
            self.assertEqual((res2["updated"], res2["skipped"]), (0, 2))

            rc, out = run_cli("search", "overlay", "--json")
            self.assertEqual(rc, 0)
            hits = json.loads(out)
            self.assertEqual(len(hits), 1)
            self.assertEqual(hits[0]["title"], "Alpha Note")

            rc, out = run_cli("stats", "--json")
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out)["active_documents"], 2)


if __name__ == "__main__":
    unittest.main()
