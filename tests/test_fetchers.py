import tempfile
import unittest
from pathlib import Path

from kiwix_delta import DeltaStore, LocalDocsDeltaFetcher, extract_text_from_html


class HTMLTests(unittest.TestCase):
    def test_void_tags_do_not_unbalance_skipped_blocks(self):
        for tag in "area base br col embed hr img input link meta param source track wbr".split():
            for wrapper in ('div class="navbox"', 'sup', 'aside', 'span class="reference"'):
                for end in ('>', '/>'):
                    with self.subTest(tag=tag, wrapper=wrapper, end=end):
                        _, body = extract_text_from_html(
                            f'<p>before</p><{wrapper}><span><{tag}{end}hidden</span>'
                            f'still hidden</{wrapper.split()[0]}><h2>Next</h2><p>after</p>'
                        )
                        self.assertEqual(body, "before\n\n## Next\n\nafter")

    def test_visible_break_and_skipped_class_on_void_tag(self):
        _, body = extract_text_from_html('<p>line<br>two<img class="navbox"> finished</p>')
        self.assertEqual(body, "line\ntwo finished")


class LocalTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "docs"
        self.root.mkdir()
        self.store = DeltaStore(self.root.parent / "delta.db")
        self.addCleanup(self.store.close)
        self.fetcher = LocalDocsDeltaFetcher(self.store, extensions=[".md"])

    def test_links_and_replaced_documents(self):
        outside = self.root.parent / "outside"
        outside.mkdir()
        secret = outside / "private.md"
        secret.write_text("private")
        safe = self.root / "safe.md"
        safe.write_text("safe")
        replaced = self.root / "replaced.md"
        replaced.write_text("old")
        self.fetcher.sync_directory(self.root)
        replaced.unlink()
        replaced.symlink_to(secret)
        (self.root / "alias.md").symlink_to(safe)
        (self.root / "escape").symlink_to(outside, target_is_directory=True)
        (self.root / "loop").symlink_to(self.root, target_is_directory=True)
        stats = self.fetcher.sync_directory(self.root)
        self.assertEqual((stats.checked, stats.deleted, stats.errors), (1, 1, 0))
        self.assertEqual(self.store.stats()["active_documents"], 1)
        self.assertFalse(self.store.search("private"))
        with self.assertRaises(ValueError):
            self.fetcher.sync_directory(self.root / "escape")

    def test_markdown_only_resync_includes_bench(self):
        (self.root / "bench").mkdir()
        for i in range(7):
            directory = self.root if i < 3 else self.root / "bench"
            (directory / f"{i}.md").write_text(f"# Document {i}")
        for ext in ("yaml", "yml", "json", "toml"):
            (self.root / f"config.{ext}").write_text("config")
        LocalDocsDeltaFetcher(self.store).sync_directory(self.root)
        stats = self.fetcher.sync_directory(self.root)
        self.assertEqual((stats.checked, stats.deleted, stats.errors), (7, 4, 0))
        self.assertEqual(self.store.stats()["active_documents"], 7)

    def test_relabel_and_oversize_invalidation(self):
        doc = self.root / "note.md"
        doc.write_text("# Manual\r\nTelescope\r\n")
        self.fetcher.sync_directory(self.root)
        self.assertEqual(self.store.get("local:docs:note.md").content, "# Manual\nTelescope\n")
        other = LocalDocsDeltaFetcher(self.store, library="new")
        self.assertEqual(other.sync_directory(self.root).updated, 1)
        self.assertFalse(self.store.search("Telescope", "local"))
        self.assertEqual(self.store.search("Telescope", "new")[0].path, "/delta/new/note.md")
        limited = LocalDocsDeltaFetcher(self.store, library="new", max_file_bytes=8)
        self.assertEqual(limited.sync_directory(self.root).deleted, 1)
        self.assertFalse(self.store.search("Telescope"))
        self.assertEqual(other.sync_directory(self.root).updated, 1)

    def test_interrupted_enumeration_keeps_index(self):
        from unittest.mock import patch
        doc = self.root / "note.md"
        doc.write_text("# Manual\nTelescope")
        self.fetcher.sync_directory(self.root)
        with patch.object(self.fetcher, "_iter_files", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.fetcher.sync_directory(self.root)
        self.assertEqual(self.store.search("Telescope")[0].title, "Manual")


class SimulatedOutages(unittest.TestCase):
    def setUp(self):
        from kiwix_delta import HttpResponse, WikipediaDeltaFetcher
        from unittest.mock import Mock
        self.response = HttpResponse
        self.transport = Mock()
        self.store = DeltaStore(":memory:")
        self.addCleanup(self.store.close)
        self.fetch = WikipediaDeltaFetcher(self.store, transport=self.transport)
        self.transport.return_value = HttpResponse(200, {"ETag": '"1/a"'}, b"<p>Original</p>")
        self.assertEqual(self.fetch.sync_titles(["Test"], check_revids=False).updated, 1)
        self.transport.reset_mock()

    def test_abort_batch_then_retry_without_data_loss(self):
        from http.client import IncompleteRead
        for check in [True, False]:
            for failure in [TimeoutError(), IncompleteRead(b"partial"), self.response(429, {}, b""), self.response(503, {}, b"")]:
                self.transport.reset_mock()
                self.transport.side_effect = [failure]
                result = self.fetch.sync_titles(["Test", "More", "Last"], check_revids=check)
                self.assertEqual((result.errors, self.transport.call_count), (1, 1))
                self.assertEqual(self.store.search("Original")[0].revid, "1")
        self.transport.side_effect = [self.response(200, {"ETag": '"2/b"'}, b"<p>Changed</p>")]
        self.assertEqual(self.fetch.sync_titles(["Test"], check_revids=False).updated, 1)
        self.assertEqual(self.store.search("Changed")[0].revid, "2")

    def test_inconsistent_revision_or_empty_body_retains_checkpoint(self):
        batch = self.response(200, {}, b'{"query":{"pages":[{"title":"Test","revisions":[{"revid":2}]}]}}')
        for body in [self.response(304, {}, b""), self.response(200, {}, b""),
                     self.response(200, {"ETag": '"3/b"'}, b"<p>Different</p>")]:
            self.transport.side_effect = [batch, body]
            self.assertEqual(self.fetch.sync_titles(["Test"]).errors, 1)
            self.assertEqual(self.store.get_sync_state("wikipedia_en", "Test").revid, "1")
            self.assertEqual(self.store.search("Original")[0].revid, "1")
