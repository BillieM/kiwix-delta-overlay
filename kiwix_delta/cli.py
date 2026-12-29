"""Command-line interface for kiwix-delta."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from typing import Sequence

from .fetchers import DEFAULT_IGNORE_DIRS, LocalDocsDeltaFetcher, WikipediaDeltaFetcher
from .store import DEFAULT_DB_PATH, DeltaStore


def _parse_titles_arg(values: Sequence[str] | None) -> list[str]:
    titles: list[str] = []
    for raw in values or []:
        for part in raw.split(","):
            t = part.strip()
            if t:
                titles.append(t)
    return titles


def _load_watchlist(path: str | Path) -> list[str]:
    p = Path(path).expanduser()
    lines = p.read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


def _cmd_init(args: argparse.Namespace) -> int:
    with DeltaStore(args.db) as store:
        info = store.stats()
    if args.json:
        print(json.dumps(info, indent=2))
    else:
        print(f"Initialized kiwix-delta store at {info['db_path']}")
    return 0


def _cmd_sync_local(args: argparse.Namespace) -> int:
    exts = [e.strip() for e in args.ext.split(",") if e.strip()] if args.ext else None
    ignore_dirs = None
    if getattr(args, "ignore_dirs", None):
        extra = {d.strip() for d in args.ignore_dirs.split(",") if d.strip()}
        if extra:
            ignore_dirs = DEFAULT_IGNORE_DIRS | extra
    source_ids = [args.source or f"local:{Path(path).expanduser().resolve().name}" for path in args.directories]
    if len(set(source_ids)) != len(source_ids):
        print("Each directory needs a unique source. Run sync-local separately with distinct --source values.",
              file=sys.stderr)
        return 2

    results = []
    with DeltaStore(args.db) as store:
        for directory in args.directories:
            fetcher = LocalDocsDeltaFetcher(
                store,
                library=args.library,
                source_id=args.source,
                extensions=exts,
                ignore_dirs=ignore_dirs,
            )
            stats = fetcher.sync_directory(directory)
            results.append(stats.to_dict())

    if args.json:
        print(json.dumps(results if len(results) > 1 else results[0], indent=2))
    else:
        for r in results:
            print(
                f"[{r['source_id']}] checked={r['checked']} updated={r['updated']} "
                f"skipped={r['skipped']} deleted={r['deleted']} errors={r['errors']} "
                f"({r['duration_ms']:.1f} ms)"
            )
            for msg in r["error_messages"]:
                print(f"  error: {msg}", file=sys.stderr)
    return int(any(r["errors"] for r in results))


def _cmd_sync_wiki(args: argparse.Namespace) -> int:
    titles = _parse_titles_arg(args.titles)
    if args.watchlist:
        titles.extend(_load_watchlist(args.watchlist))

    with DeltaStore(args.db) as store:
        fetcher = WikipediaDeltaFetcher(
            store,
            lang=args.lang,
            library=args.library,
            source_id=args.source,
        )
        if args.current_events:
            titles.extend(fetcher.current_events_titles(days=args.days))
        if args.rss:
            titles.extend(fetcher.fetch_rss_titles(args.rss, limit=args.rss_limit))

        if not titles:
            print("No Wikipedia titles specified (use --titles, --watchlist, --current-events, or --rss).", file=sys.stderr)
            return 2

        stats = fetcher.sync_titles(titles, check_revids=not args.no_revid_check)

    if args.json:
        print(json.dumps(stats.to_dict(), indent=2))
    else:
        print(
            f"[{stats.source_id}] checked={stats.checked} updated={stats.updated} "
            f"skipped={stats.skipped} deleted={stats.deleted} errors={stats.errors} "
            f"({stats.duration_ms:.1f} ms)"
        )
        for msg in stats.error_messages:
            print(f"  error: {msg}", file=sys.stderr)
    return 0 if stats.errors == 0 else 1


def _cmd_search(args: argparse.Namespace) -> int:
    with DeltaStore(args.db, read_only=True) as store:
        hits = store.search(query=args.query, library=args.library, limit=args.limit)

    if args.json:
        print(json.dumps([h.to_dict() for h in hits], ensure_ascii=False, indent=2))
        return 0

    if not hits:
        print("No delta matches found.")
        return 0

    for idx, h in enumerate(hits, 1):
        rev = f" rev={h.revid}" if h.revid else ""
        print(f"{idx}. [delta] ({h.library}) {h.title}  [updated={h.updated_at}{rev}]")
        print(f"   path: {h.path}")
        if h.snippet:
            print(f"   {h.snippet}")
    return 0


def _cmd_stats(args: argparse.Namespace) -> int:
    with DeltaStore(args.db, read_only=True) as store:
        info = store.stats()

    if args.json:
        print(json.dumps(info, indent=2))
        return 0

    print(f"DB Path:       {info['db_path']} ({info['db_bytes']:,} bytes)")
    print(f"Active Docs:   {info['active_documents']} (FTS5 indexed: {info['fts_indexed']})")
    print(f"Tombstones:    {info['tombstones']}")
    print(f"Sync Entries:  {info['sync_state_entries']}")
    print(f"Latest Sync:   {info['latest_fetched_at'] or '(never)'}")
    if info["by_library"]:
        libs = ", ".join(f"{k}={v}" for k, v in info["by_library"].items())
        print(f"By Library:    {libs}")
    if info["by_source"]:
        srcs = ", ".join(f"{k}={v}" for k, v in info["by_source"].items())
        print(f"By Source:     {srcs}")
    return 0


def _cmd_prune(args: argparse.Namespace) -> int:
    with DeltaStore(args.db) as store:
        result = store.prune(older_than_days=args.older_than_days, vacuum=args.vacuum)

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"Pruned {result['purged_tombstones']} tombstoned document(s).")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kiwix-delta",
        description="Incremental SQLite FTS5 delta overlay for static Kiwix ZIM libraries.",
    )
    parser.add_argument(
        "--db",
        default=None,
        help=f"Path to delta SQLite database (default: $KIWIX_DELTA_DB or {DEFAULT_DB_PATH})",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize the delta SQLite FTS5 database")
    p_init.add_argument("--json", action="store_true", help="Output JSON")
    p_init.set_defaults(func=_cmd_init)

    p_local = sub.add_parser("sync-local", help="Incrementally sync one or more local doc directories")
    p_local.add_argument("directories", nargs="+", help="Local directory path(s) to scan")
    p_local.add_argument("--library", default="local", help="Logical library name (default: local)")
    p_local.add_argument("--source", default=None, help="Override source_id (default: local:<dir_name>)")
    p_local.add_argument("--ext", default=None, help="Comma-separated file extensions (e.g. .md,.txt)")
    p_local.add_argument(
        "--ignore-dirs",
        default=None,
        help="Comma-separated directory names to ignore in addition to defaults (e.g. drafts,archive)",
    )
    p_local.add_argument("--json", action="store_true", help="Output JSON")
    p_local.set_defaults(func=_cmd_sync_local)

    p_wiki = sub.add_parser("sync-wiki", help="Incrementally sync Wikipedia articles via revid/ETag diff")
    p_wiki.add_argument("--titles", action="append", help="Article title(s), comma-separated or repeatable")
    p_wiki.add_argument("--watchlist", default=None, help="Path to newline-delimited title watchlist")
    p_wiki.add_argument("--current-events", action="store_true", help="Include Wikipedia Portal:Current events")
    p_wiki.add_argument("--days", type=int, default=2, help="Days of Current events subpages (default: 2)")
    p_wiki.add_argument("--rss", default=None, help="Optional Atom/RSS feed URL of recent pages")
    p_wiki.add_argument("--rss-limit", type=int, default=25, help="Max titles from RSS feed (default: 25)")
    p_wiki.add_argument("--lang", default="en", help="Wikipedia language edition (default: en)")
    p_wiki.add_argument("--library", default=None, help="Override library name (default: wikipedia_<lang>)")
    p_wiki.add_argument("--source", default=None, help="Override source_id (default: wikipedia_<lang>)")
    p_wiki.add_argument("--no-revid-check", action="store_true", help="Skip MediaWiki revid batch check and rely on REST ETag/304")
    p_wiki.add_argument("--json", action="store_true", help="Output JSON")
    p_wiki.set_defaults(func=_cmd_sync_wiki)

    p_search = sub.add_parser("search", help="Search the delta FTS5 index")
    p_search.add_argument("query", help="Full-text search query")
    p_search.add_argument("--library", default="all", help="Library filter or 'all' (default: all)")
    p_search.add_argument("--limit", type=int, default=8, help="Max results (default: 8)")
    p_search.add_argument("--json", action="store_true", help="Output JSON")
    p_search.set_defaults(func=_cmd_search)

    p_stats = sub.add_parser("stats", help="Show delta store statistics")
    p_stats.add_argument("--json", action="store_true", help="Output JSON")
    p_stats.set_defaults(func=_cmd_stats)

    p_prune = sub.add_parser("prune", help="Purge old deletion tombstones and optimize FTS5")
    p_prune.add_argument("--older-than-days", type=int, default=30, help="Purge tombstones older than N days (0 = all)")
    p_prune.add_argument("--vacuum", action="store_true", help="Run SQLite VACUUM after pruning")
    p_prune.add_argument("--json", action="store_true", help="Output JSON")
    p_prune.set_defaults(func=_cmd_prune)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except (sqlite3.Error, OSError) as exc:
        print(f"kiwix-delta: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
