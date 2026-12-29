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
