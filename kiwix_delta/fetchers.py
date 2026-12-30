"""Pluggable incremental fetchers for kiwix-delta (Wikipedia REST/MediaWiki + local docs)."""

from __future__ import annotations

import json
import os
import re
import stat
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from http.client import HTTPException
from pathlib import Path
from typing import BinaryIO, Callable, Iterable, Sequence

from .store import DeltaStore, sha256_text, utc_now_iso

DEFAULT_USER_AGENT = "kiwix-delta/0.1"

DEFAULT_LOCAL_EXTENSIONS: frozenset[str] = frozenset(
    {".md", ".markdown", ".txt", ".rst", ".org", ".adoc", ".yaml", ".yml", ".toml", ".json"}
)

DEFAULT_IGNORE_DIRS: frozenset[str] = frozenset(
    {".git", ".hg", ".svn", ".venv", "venv", "node_modules", "__pycache__", ".mypy_cache", ".pytest_cache"}
)


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes
    url: str = ""

    def header(self, name: str, default: str = "") -> str:
        needle = name.lower()
        for k, v in self.headers.items():
            if k.lower() == needle:
                return v
        return default

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")


HttpTransport = Callable[[str, dict[str, str], float], HttpResponse]


def _validate_http_url(url: str) -> None:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Expected an HTTP or HTTPS URL")


class _NoAutoRedirect(urllib.request.HTTPRedirectHandler):
    # urllib's default handler consumes the entire redirect body before following.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _read_response(stream: BinaryIO, max_bytes: int = 10 * 1024 * 1024) -> bytes:
    body = stream.read(max_bytes + 1)
    if len(body) > max_bytes:
        raise ValueError(f"HTTP response exceeds {max_bytes} bytes")
    return body


def default_http_transport(url: str, headers: dict[str, str], timeout: float) -> HttpResponse:
    _validate_http_url(url)
    opener = urllib.request.build_opener(_NoAutoRedirect())
    for _ in range(11):
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with opener.open(req, timeout=timeout) as resp:
                return HttpResponse(
                    status=resp.status,
                    headers=dict(resp.headers.items()),
                    body=_read_response(resp),
                    url=resp.geturl(),
                )
        except urllib.error.HTTPError as exc:
            with exc:
                location = exc.headers.get("Location") if exc.headers else None
                if exc.code in (301, 302, 303, 307, 308) and location:
                    url = urllib.parse.urljoin(url, location)
                    _validate_http_url(url)
                    continue
                return HttpResponse(
                    status=exc.code,
                    headers=dict(exc.headers.items()) if exc.headers else {},
                    body=_read_response(exc) if exc.fp is not None else b"",
                    url=url,
                )
    raise ValueError("Too many HTTP redirects")


@dataclass
class SyncStats:
    source_id: str
    checked: int = 0
    updated: int = 0
    skipped: int = 0
    deleted: int = 0
    errors: int = 0
    duration_ms: float = 0.0
    error_messages: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "source_id": self.source_id,
            "checked": self.checked,
            "updated": self.updated,
            "skipped": self.skipped,
            "deleted": self.deleted,
            "errors": self.errors,
            "duration_ms": round(self.duration_ms, 2),
            "error_messages": list(self.error_messages),
        }


class _ReadableHTMLParser(HTMLParser):
    """Lightweight stdlib HTML-to-markdown/text extractor for Wikipedia REST HTML."""

    _VOID_TAGS = frozenset(
        "area base br col embed hr img input link meta param source track wbr".split()
    )
    _SKIP_TAGS = frozenset({"aside", "script", "style", "noscript", "svg", "iframe", "sup"})
    _SKIP_CLASSES = frozenset(
        {
            "navbox",
            "vertical-navbox",
            "sistersitebox",
            "mw-editsection",
            "reference",
            "reflist",
            "mw-references-wrap",
            "noprint",
            "hatnote",
            "shortdescription",
            "toc",
        }
    )

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_stack: list[str] = []
        self._in_title = False
        self._in_h1 = False
        self._title_parts: list[str] = []
        self._h1_parts: list[str] = []
        self._chunks: list[str] = []
        self._heading_level: int | None = None
        self._heading_buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        classes = set(attr_map.get("class", "").split())

        if t in self._VOID_TAGS:
            if t == "br" and not self._skip_stack and not classes & self._SKIP_CLASSES:
                self._chunks.append("\n")
            return

        if self._skip_stack or t in self._SKIP_TAGS or classes & self._SKIP_CLASSES:
            self._skip_stack.append(t)
            return

        if t == "title":
            self._in_title = True
        elif t == "h1":
            self._in_h1 = True
        elif t in ("h2", "h3", "h4", "h5"):
            self._heading_level = int(t[1])
            self._heading_buf = []
        elif t in ("p", "div", "section", "blockquote", "pre", "tr"):
            self._chunks.append("\n")
        elif t == "li":
            self._chunks.append("\n- ")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        # HTMLParser also emits an end event for XHTML-style <img/> etc.
        if t in self._VOID_TAGS:
            return
        if self._skip_stack:
            # Closing a parent implicitly closes optional descendants.
            for i in range(len(self._skip_stack) - 1, -1, -1):
                if self._skip_stack[i] == t:
                    del self._skip_stack[i:]
                    break
            return

        if t == "title":
            self._in_title = False
        elif t == "h1":
            self._in_h1 = False
        elif t in ("h2", "h3", "h4", "h5") and self._heading_level is not None:
            heading = re.sub(r"\s+", " ", "".join(self._heading_buf)).strip()
            if heading:
                self._chunks.append(f"\n\n{'#' * self._heading_level} {heading}\n\n")
            self._heading_level = None
            self._heading_buf = []
        elif t in ("p", "blockquote", "pre", "table"):
            self._chunks.append("\n\n")

    def handle_data(self, data: str) -> None:
        if self._skip_stack:
            return
        if self._in_title:
            self._title_parts.append(data)
            return
        if self._in_h1:
            self._h1_parts.append(data)
            return
        if self._heading_level is not None:
            self._heading_buf.append(data)
            return
        self._chunks.append(data)

    def result(self) -> tuple[str, str]:
        h1 = re.sub(r"\s+", " ", "".join(self._h1_parts)).strip()
        title = h1 or re.sub(r"\s+", " ", "".join(self._title_parts)).replace(" - Wikipedia", "").strip()
        raw = "".join(self._chunks)
        lines = [re.sub(r"[ \t\r\f\v]+", " ", line).strip() for line in raw.splitlines()]
        text = "\n".join(lines)
        text = re.sub(r"\n{3,}", "\n\n", text).strip()
        return title, text


def extract_text_from_html(html_text: str) -> tuple[str, str]:
    """Convert HTML into `(title, clean_markdown_text)` using only Python stdlib."""
    parser = _ReadableHTMLParser()
    parser.feed(html_text)
    parser.close()
    return parser.result()


def _extract_summary(text: str, max_chars: int = 280) -> str:
    for para in re.split(r"\n{2,}", text.strip()):
        cleaned = para.strip()
        if not cleaned or cleaned.startswith("#") or cleaned.startswith("---"):
            continue
        cleaned = re.sub(r"\s+", " ", cleaned)
        if len(cleaned) > max_chars:
            return cleaned[: max_chars - 3].rstrip() + "..."
        return cleaned
    return ""


def _parse_etag_revid(etag: str) -> str:
    """Extract numeric MediaWiki revision ID from RESTBase ETag like W/\"123456789/uuid\"."""
    m = re.search(r'"(\d+)(?:/|")', etag or "")
    return m.group(1) if m else ""


class WikipediaDeltaFetcher:
    """Incremental Wikipedia REST / MediaWiki diff fetcher.

    Minimizes bandwidth and DB writes via three layers:
    1. Batch MediaWiki `revid` pre-check (skips unchanged pages with 0 body fetches).
    2. Conditional HTTP (`If-None-Match` / `If-Modified-Since` -> `304 Not Modified`).
    3. Content `sha256` dedupe in `DeltaStore.upsert_document()`.
    """

    def __init__(
        self,
        store: DeltaStore,
        *,
        lang: str = "en",
        library: str | None = None,
        source_id: str | None = None,
        timeout: float = 20.0,
        user_agent: str | None = None,
        transport: HttpTransport | None = None,
    ) -> None:
        self.store = store
        if not re.fullmatch(r"[a-z]{2,12}(?:-[a-z0-9]{1,8})*", lang):
            raise ValueError("Invalid Wikipedia language code")
        self.lang = lang
        self.library = library or f"wikipedia_{self.lang}"
        self.source_id = source_id or f"wikipedia_{self.lang}"
        self.timeout = timeout
        self.user_agent = user_agent or os.getenv("KIWIX_DELTA_USER_AGENT") or DEFAULT_USER_AGENT
        self.transport: HttpTransport = transport or default_http_transport
        self.api_base = f"https://{self.lang}.wikipedia.org/w/api.php"
        self.rest_base = f"https://{self.lang}.wikipedia.org/api/rest_v1"
        self.wiki_base = f"https://{self.lang}.wikipedia.org/wiki"

    def _doc_id(self, title: str) -> str:
        slug = re.sub(r"\s+", "_", title.strip())
        return f"wiki:{self.lang}:{slug}"

    def _doc_path(self, title: str) -> str:
        slug = urllib.parse.quote(re.sub(r"\s+", "_", title.strip()), safe="/():,-'._~!")
        return f"/delta/{self.library}/{slug}"

    def _canonical_url(self, title: str) -> str:
        slug = urllib.parse.quote(re.sub(r"\s+", "_", title.strip()), safe="/():,-'._~!")
        return f"{self.wiki_base}/{slug}"

    def _batch_check_revisions(self, titles: Sequence[str]) -> dict[str, dict[str, object]]:
        """Query MediaWiki Action API in batches of 50 to get latest revid + timestamp."""
        info_map: dict[str, dict[str, object]] = {}
        for i in range(0, len(titles), 50):
            batch = titles[i : i + 50]
            params = urllib.parse.urlencode(
                {
                    "action": "query",
                    "prop": "revisions|info",
                    "rvprop": "ids|timestamp",
                    "format": "json",
                    "formatversion": "2",
                    "redirects": "1",
                    "titles": "|".join(batch),
                }
            )
            url = f"{self.api_base}?{params}"
            resp = self.transport(url, {"User-Agent": self.user_agent, "Accept": "application/json"}, self.timeout)
            if resp.status != 200:
                retry = resp.header("Retry-After")
                hint = f" (Retry-After: {retry})" if retry else ""
                raise RuntimeError(f"HTTP {resp.status}{hint}")
            payload = json.loads(resp.text)
            if "error" in payload or "query" not in payload:
                raise RuntimeError("MediaWiki revision query failed")

            query_obj = payload.get("query") or {}
            # Track normalization and redirect mappings back to requested title
            norm_map = {n["from"]: n["to"] for n in query_obj.get("normalized", []) if "from" in n and "to" in n}
            redir_map = {r["from"]: r["to"] for r in query_obj.get("redirects", []) if "from" in r and "to" in r}
            pages_by_title: dict[str, dict[str, object]] = {}
            for page in query_obj.get("pages", []):
                ptitle = str(page.get("title") or "")
                if ptitle:
                    pages_by_title[ptitle] = page

            for raw_title in batch:
                resolved = norm_map.get(raw_title, raw_title)
                resolved = redir_map.get(resolved, resolved)
                page = pages_by_title.get(resolved) or pages_by_title.get(raw_title)
                if page is not None:
                    info_map[raw_title] = page
        return info_map

    def sync_titles(
        self,
        titles: Iterable[str],
        *,
        check_revids: bool = True,
    ) -> SyncStats:
        """Incrementally sync a list of Wikipedia titles into `DeltaStore`."""
        t0 = time.perf_counter()
        stats = SyncStats(source_id=self.source_id)
        cleaned_titles: list[str] = []
        seen: set[str] = set()
        for raw in titles:
            t = raw.strip()
            if not t or t.startswith("#"):
                continue
            if t not in seen:
                seen.add(t)
                cleaned_titles.append(t)

        if not cleaned_titles:
            stats.duration_ms = (time.perf_counter() - t0) * 1000.0
            return stats

        rev_info: dict[str, dict[str, object]] = {}
        if check_revids:
            try:
                rev_info = self._batch_check_revisions(cleaned_titles)
            except Exception as exc:
                stats.errors += 1
                stats.error_messages.append(f"revid batch check failed: {exc}")
                stats.duration_ms = (time.perf_counter() - t0) * 1000.0
                return stats

        for req_title in cleaned_titles:
            stats.checked += 1
            item_key = re.sub(r"\s+", "_", req_title)
            state = self.store.get_sync_state(self.source_id, item_key)

            page_meta = rev_info.get(req_title)
            remote_revid = ""
            remote_ts = ""
            resolved_title = req_title

            if page_meta is not None:
                resolved_title = str(page_meta.get("title") or req_title)
                if page_meta.get("missing"):
                    doc_id = state.doc_id if state and state.doc_id else self._doc_id(resolved_title)
                    if self.store.mark_deleted(doc_id, source_id=self.source_id, item_key=item_key):
                        stats.deleted += 1
                    else:
                        stats.skipped += 1
                    continue
                revs = page_meta.get("revisions")
                if isinstance(revs, list) and revs:
                    first_rev = revs[0]
                    if isinstance(first_rev, dict):
                        remote_revid = str(first_rev.get("revid") or "")
                        remote_ts = str(first_rev.get("timestamp") or "")

                # Layer 1 skip: revid matches and active doc already stored -> zero body fetch!
                if (
                    remote_revid
                    and state is not None
                    and state.revid == remote_revid
                    and state.doc_id == self._doc_id(resolved_title)
                    and self.store.get(state.doc_id) is not None
                ):
                    stats.skipped += 1
                    continue

            # Layer 2: Conditional GET via Wikipedia REST API
            if (re.search(r"[\x00-\x1f\x7f-\x9f]", resolved_title)
                    or any(part in {".", ".."} for part in resolved_title.split("/"))):
                stats.errors += 1
                stats.error_messages.append(f"{req_title!r}: invalid Wikipedia title")
                continue
            slug = urllib.parse.quote(re.sub(r"\s+", "_", resolved_title), safe="():,-'._~!")
            rest_url = f"{self.rest_base}/page/html/{slug}"
            headers = {
                "User-Agent": self.user_agent,
                "Accept": "text/html; charset=utf-8",
            }
            if state is not None and state.doc_id == self._doc_id(resolved_title):
                if state.etag:
                    headers["If-None-Match"] = state.etag
                if state.last_modified:
                    headers["If-Modified-Since"] = state.last_modified

            try:
                resp = self.transport(rest_url, headers, self.timeout)
            except Exception as exc:
                stats.errors += 1
                stats.error_messages.append(f"{req_title}: {exc}")
                if isinstance(exc, (OSError, HTTPException)):
                    break
                continue

            if resp.status == 304:
                if (not state or state.doc_id != self._doc_id(resolved_title)
                        or not self.store.get(state.doc_id) or (remote_revid and remote_revid != state.revid)):
                    stats.errors += 1
                    stats.error_messages.append(f"{req_title}: 304 without matching local revision")
                    continue
                stats.skipped += 1
                continue

            if resp.status == 404:
                doc_id = state.doc_id if state and state.doc_id else self._doc_id(resolved_title)
                if self.store.mark_deleted(doc_id, source_id=self.source_id, item_key=item_key):
                    stats.deleted += 1
                else:
                    stats.skipped += 1
                continue

            if resp.status != 200:
                stats.errors += 1
                retry = resp.header("Retry-After")
                hint = f" (Retry-After: {retry})" if retry else ""
                stats.error_messages.append(f"{req_title}: HTTP {resp.status}{hint}")
                if resp.status == 429 or resp.status >= 500 or retry:
                    break
                continue

            parsed_title, body_text = extract_text_from_html(resp.text)
            final_title = resolved_title or parsed_title or req_title
            if not body_text:
                stats.errors += 1
                stats.error_messages.append(f"{req_title}: empty article body")
                continue

            etag = resp.header("ETag")
            last_modified = resp.header("Last-Modified")
            rest_revid = _parse_etag_revid(etag)
            if remote_revid and rest_revid and remote_revid != rest_revid:
                stats.errors += 1
                stats.error_messages.append(f"{req_title}: REST revision {rest_revid} differs from {remote_revid}")
                continue
            effective_revid = remote_revid or rest_revid
            summary = _extract_summary(body_text)
            doc_id = self._doc_id(final_title)
            updated_at = remote_ts or utc_now_iso()

            changed, _doc = self.store.upsert_document(
                doc_id=doc_id,
                source_id=self.source_id,
                library=self.library,
                title=final_title,
                path=self._doc_path(final_title),
                content=body_text,
                summary=summary,
                url=self._canonical_url(final_title),
                revid=effective_revid,
                updated_at=updated_at,
                metadata={
                    "lang": self.lang,
                    "etag": etag,
                    "last_modified": last_modified,
                    "rest_url": rest_url,
                },
                item_key=item_key,
                etag=etag,
                last_modified=last_modified,
            )
            if changed:
                stats.updated += 1
            else:
                stats.skipped += 1

        stats.duration_ms = (time.perf_counter() - t0) * 1000.0
        return stats

    def current_events_titles(self, days: int = 2, *, reference_date: datetime | None = None) -> list[str]:
        """Build Wikipedia Portal:Current events daily page titles for the last `days` days."""
        base = reference_date or datetime.now(timezone.utc)
        titles = ["Portal:Current events"]
        for offset in range(max(0, int(days))):
            day = base - timedelta(days=offset)
            # Wikipedia format: Portal:Current_events/2026_December_24
            titles.append(f"Portal:Current events/{day.year} {day.strftime('%B')} {day.day}")
        return titles

    def fetch_rss_titles(self, feed_url: str, *, limit: int = 25) -> list[str]:
        """Parse an Atom or RSS feed (e.g. MediaWiki recentchanges feed) into article titles."""
        resp = self.transport(
            feed_url,
            {"User-Agent": self.user_agent, "Accept": "application/atom+xml, application/rss+xml, application/xml"},
            self.timeout,
        )
        if resp.status != 200:
            raise RuntimeError(f"RSS/Atom feed HTTP {resp.status}: {feed_url}")

        root = ET.fromstring(resp.text)
        titles: list[str] = []
        seen: set[str] = set()

        # RSS <item><title>
        for item in root.findall(".//item"):
            t = (item.findtext("title") or "").strip()
            if t and t not in seen:
                seen.add(t)
                titles.append(t)
            if len(titles) >= limit:
                return titles

        # Atom <entry><title>
        atom_ns = "{http://www.w3.org/2005/Atom}"
        for entry in root.findall(f".//{atom_ns}entry"):
            t = (entry.findtext(f"{atom_ns}title") or "").strip()
            if t and t not in seen:
                seen.add(t)
                titles.append(t)
            if len(titles) >= limit:
                return titles
        return titles

    def sync_rss_feed(self, feed_url: str, *, limit: int = 25, check_revids: bool = True) -> SyncStats:
        titles = self.fetch_rss_titles(feed_url, limit=limit)
        return self.sync_titles(titles, check_revids=check_revids)


def _extract_local_title(rel_path: Path, text: str) -> str:
    """Extract document title from YAML frontmatter, first Markdown heading, or filename."""
    stripped = text.lstrip()
    if stripped.startswith("---"):
        end_idx = stripped.find("\n---", 3)
        if end_idx != -1:
            frontmatter = stripped[3:end_idx]
            m = re.search(r"^\s*title\s*:\s*[\"']?(.+?)[\"']?\s*$", frontmatter, re.MULTILINE)
            if m:
                return m.group(1).strip()

    for line in text.splitlines()[:30]:
        m = re.match(r"^\s*#\s+(.+?)\s*#*\s*$", line)
        if m:
            return m.group(1).strip()

    stem = rel_path.stem.replace("-", " ").replace("_", " ").strip()
    return stem or rel_path.name


class LocalDocsDeltaFetcher:
    """Incremental fetcher for local Markdown/text/runbook directories.

    Fast two-stage skip:
    1. `(mtime_ns, size_bytes)` unchanged -> skip without reading file bytes.
    2. `sha256` unchanged (e.g. `touch`ed file) -> refresh `sync_state` only, skip FTS5 rewrite.
    Deleted files are cleanly tombstoned via `DeltaStore.mark_deleted()`.
    """

    def __init__(
        self,
        store: DeltaStore,
        *,
        library: str = "local",
        source_id: str | None = None,
        extensions: Iterable[str] | None = None,
        ignore_dirs: Iterable[str] | None = None,
        max_file_bytes: int = 2 * 1024 * 1024,
    ) -> None:
        self.store = store
        self.library = library.strip() or "local"
        self.source_id = source_id
        self.extensions = frozenset(
            (e.lower() if e.startswith(".") else f".{e.lower()}")
            for e in (extensions or DEFAULT_LOCAL_EXTENSIONS)
        )
        self.ignore_dirs = frozenset(ignore_dirs or DEFAULT_IGNORE_DIRS)
        if max_file_bytes < 0:
            raise ValueError("max_file_bytes must be non-negative")
        self.max_file_bytes = max_file_bytes

    def _iter_files(self, root: Path) -> Iterable[tuple[Path, int]]:
        # Keep reads relative to the open directory, even if a parent is
        # replaced by a link after validation. dir_fd lasts until the next yield.
        def approved(path: Path) -> bool:
            return not path.is_symlink() and path.resolve().is_relative_to(root)

        def abort_walk(error: OSError) -> None:
            # Never tombstone a subtree we couldn't enumerate.
            raise error

        for dirpath, dirnames, filenames, dir_fd in os.fwalk(
            root, follow_symlinks=False, onerror=abort_walk
        ):
            parent = Path(dirpath)
            dirnames[:] = sorted(
                d for d in dirnames
                if d not in self.ignore_dirs and not d.startswith(".") and approved(parent / d)
            )
            for fname in sorted(filenames):
                fpath = parent / fname
                if not fname.startswith(".") and fpath.suffix.lower() in self.extensions and approved(fpath):
                    yield fpath, dir_fd

    def sync_directory(self, directory: str | Path) -> SyncStats:
        t0 = time.perf_counter()
        root = Path(directory).expanduser()
        if root.is_symlink():
            raise ValueError(f"Document root cannot be a symlink: {root}")
        root = root.resolve()
        if not root.is_dir():
            raise FileNotFoundError(f"Directory does not exist: {root}")

        source_id = self.source_id or f"local:{root.name}"
        stats = SyncStats(source_id=source_id)

        existing_states = self.store.list_sync_state(source_id)
        seen_keys: set[str] = set()

        for fpath, dir_fd in self._iter_files(root):
            rel = fpath.relative_to(root)
            item_key = rel.as_posix()
            seen_keys.add(item_key)
            stats.checked += 1

            try:
                st = os.stat(fpath.name, dir_fd=dir_fd, follow_symlinks=False)
                if not stat.S_ISREG(st.st_mode):
                    seen_keys.discard(item_key)
                    continue
            except OSError as exc:
                stats.errors += 1
                stats.error_messages.append(f"{item_key}: {exc}")
                continue

            if st.st_size > self.max_file_bytes:
                seen_keys.discard(item_key)
                if item_key not in existing_states:
                    stats.skipped += 1
                continue

            state = existing_states.get(item_key)
            doc_id = f"{source_id}:{item_key}"

            url = fpath.as_uri()
            current = state is not None and self.store.matches_local_document(
                doc_id, self.library, url, state.sha256,
            )
            # Stage 1 fast skip: (mtime_ns, size) match and active doc exists
            if (
                state is not None
                and state.mtime_ns == st.st_mtime_ns
                and state.size_bytes == st.st_size
                and current
            ):
                stats.skipped += 1
                continue

            try:
                fd = os.open(fpath.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
                with os.fdopen(fd, "rb") as stream:
                    st = os.fstat(fd)
                    if not stat.S_ISREG(st.st_mode):
                        seen_keys.discard(item_key)
                        continue
                    data = stream.read(self.max_file_bytes + 1)
                    if len(data) > self.max_file_bytes:
                        seen_keys.discard(item_key)
                        if state is None:
                            stats.skipped += 1
                        continue
                    after = os.fstat(fd)
                    if (after.st_size, after.st_mtime_ns) != (st.st_size, st.st_mtime_ns):
                        raise OSError("File changed while being indexed")
                content = data.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
            except OSError as exc:
                stats.errors += 1
                stats.error_messages.append(f"{item_key}: {exc}")
                continue

            digest = sha256_text(content)

            # Stage 2 skip: content hash identical despite mtime touch
            if (
                state is not None
                and state.sha256 == digest
                and current
            ):
                self.store.touch_sync_state(
                    source_id,
                    item_key,
                    doc_id=doc_id,
                    sha256=digest,
                    mtime_ns=st.st_mtime_ns,
                    size_bytes=st.st_size,
                )
                stats.skipped += 1
                continue

            title = _extract_local_title(rel, content)
            summary = _extract_summary(content)
            updated_at = (
                datetime.fromtimestamp(st.st_mtime, tz=timezone.utc)
                .replace(microsecond=0)
                .isoformat()
                .replace("+00:00", "Z")
            )
            doc_path = f"/delta/{self.library}/{item_key}"

            changed, _doc = self.store.upsert_document(
                doc_id=doc_id,
                source_id=source_id,
                library=self.library,
                title=title,
                path=doc_path,
                content=content,
                summary=summary,
                url=url,
                revid=digest[:12],
                sha256=digest,
                updated_at=updated_at,
                metadata={"file_path": str(fpath), "rel_path": item_key},
                item_key=item_key,
                mtime_ns=st.st_mtime_ns,
                size_bytes=st.st_size,
            )
            if changed:
                stats.updated += 1
            else:
                stats.skipped += 1

        # Stage 3: Cleanly tombstone deleted files
        for old_key, old_state in existing_states.items():
            if old_key not in seen_keys:
                doc_id = old_state.doc_id or f"{source_id}:{old_key}"
                if self.store.mark_deleted(doc_id, source_id=source_id, item_key=old_key):
                    stats.deleted += 1

        stats.duration_ms = (time.perf_counter() - t0) * 1000.0
        return stats
