"""Merged search and article lookup overlay: fresh delta.db ahead of static Kiwix ZIMs."""

from __future__ import annotations

import asyncio
import re
import sqlite3
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any, Callable, ContextManager, Iterable, Protocol, Sequence
from urllib.parse import unquote

from .store import DeltaDocument, DeltaSearchHit, DeltaStore, resolve_library_alias

_ZIM_DATE_RE = re.compile(r"_(20\d{2}-\d{2}(?:-\d{2})?)$")


def normalize_title(title: str) -> str:
    """Normalize article title for cross-layer deduplication."""
    return re.sub(r"\s+", " ", title.replace("_", " ")).strip().lower()


def normalize_path(path: str) -> str:
    """Extract normalized leaf slug from a `/content/<book>/...` or `/delta/<lib>/...` path."""
    raw = path.strip().rstrip("/")
    if not raw:
        return ""
    if raw.startswith("/content/"):
        parts = raw[len("/content/") :].split("/", 1)
        leaf = parts[1] if len(parts) > 1 else parts[0]
    elif raw.startswith("/delta/"):
        parts = raw[len("/delta/") :].split("/", 1)
        leaf = parts[1] if len(parts) > 1 else parts[0]
    else:
        leaf = raw
    if leaf.startswith("A/"):
        leaf = leaf[2:]
    return normalize_title(unquote(leaf) if raw.startswith("/content/") else leaf)


def canonical_library(library: str) -> str:
    """Map concrete ZIM book IDs (e.g. `wikipedia_en_all_maxi_2026-08`) to stable family names."""
    low = (library or "").strip().lower()
    if not low:
        return ""
    return resolve_library_alias(low) or low


def infer_zim_date(library: str) -> str:
    """Infer YYYY-MM snapshot stamp from a Kiwix ZIM book_id when present."""
    m = _ZIM_DATE_RE.search((library or "").strip())
    return m.group(1) if m else ""


@dataclass(frozen=True)
class OverlaySearchHit:
    """Unified search result stamped with provenance (`origin: 'delta' | 'zim'`)."""

    title: str
    path: str
    snippet: str
    library: str
    origin: str  # "delta" or "zim"
    fetched_at: str = ""
    updated_at: str = ""
    revid: str = ""
    url: str = ""
    doc_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "library": self.library,
            "title": self.title,
            "path": self.path,
            "snippet": self.snippet,
            "origin": self.origin,
            "fetched_at": self.fetched_at,
            "updated_at": self.updated_at,
            "revid": self.revid,
            "url": self.url,
            "doc_id": self.doc_id,
        }


class KiwixBackendProtocol(Protocol):
    """Minimal duck-typed subset of `kiwix_mcp.client.KiwixClient`."""

    async def search_kiwix(self, query: str, library: str = "all", limit: int = 8) -> Sequence[Any]: ...

    async def get_kiwix_article(
        self,
        title_or_path: str,
        library: str | None = None,
        section: str | None = None,
        max_chars: int = 12000,
    ) -> dict[str, Any]: ...


def _extract_markdown_sections(content: str) -> tuple[list[str], list[tuple[tuple[str, ...], str]]]:
    sections: list[str] = []
    blocks: list[tuple[tuple[str, ...], str]] = []
    current = ("Lead",)
    ancestors: list[tuple[int, str]] = []
    buf: list[str] = []

    for line in content.splitlines():
        m = re.match(r"^(#{2,6})\s+(.+?)\s*$", line)
        if m:
            if buf:
                blocks.append((current, "\n".join(buf).strip()))
                buf = []
            heading = m.group(2).strip()
            level = len(m.group(1))
            while ancestors and ancestors[-1][0] >= level:
                ancestors.pop()
            ancestors.append((level, heading))
            if level == 2:
                sections.append(heading)
            current = tuple(name for _, name in ancestors)
            buf.append(line)
        else:
            buf.append(line)
    if buf:
        blocks.append((current, "\n".join(buf).strip()))
    return sections, blocks


def format_delta_article(
    doc: DeltaDocument,
    *,
    section: str | None = None,
    max_chars: int = 12000,
) -> dict[str, Any]:
    """Format a `DeltaDocument` to match `KiwixClient.get_kiwix_article()` + provenance."""
    max_chars = max(0, min(int(max_chars), 50000))
    sections, blocks = _extract_markdown_sections(doc.content)

    if section:
        needle = section.strip().lower()
        filtered = [txt for sec, txt in blocks if txt and any(needle in name.lower() for name in sec)]
        if not filtered:
            avail = ", ".join(sections[:25]) or "none"
            body = f"Section matching {section!r} not found. Available sections: {avail}"
        else:
            body = "\n\n".join([f"# {doc.title}", *filtered])
    else:
        body = doc.content if doc.content.lstrip().startswith("# ") else f"# {doc.title}\n\n{doc.content}"

    truncated = False
    if len(body) > max_chars:
        truncated = True
        suffix = "\n\n...[truncated]"
        if sections:
            listing = "\nAvailable sections: " + ", ".join(sections[:30])
            if len(listing) + len(suffix) <= max_chars // 3:
                suffix += listing
        budget = max(0, max_chars - len(suffix))
        cut = body[:budget].rsplit("\n", 1)[0]
        if len(cut) < budget * 0.7:
            cut = body[:budget]
        body = cut.rstrip() + suffix[:max_chars]

    return {
        "title": doc.title,
        "library": doc.library,
        "path": doc.path,
        "url": doc.url,
        "section": section,
        "truncated": truncated,
        "available_sections": sections,
        "content": body.strip(),
        "origin": "delta",
        "fetched_at": doc.fetched_at,
        "updated_at": doc.updated_at,
        "revid": doc.revid,
        "doc_id": doc.doc_id,
    }


class _Distinct:
    def __init__(self):
        self.titles = set()
        self.paths = set()

    def accept(self, hit: DeltaSearchHit) -> bool:
        return self.add(hit.library, hit.title, hit.path)

    def add(self, library: str, title: str, path: str) -> bool:
        family = canonical_library(library)
        tkey = (family, normalize_title(title))
        pkey = (family, normalize_path(path))
        if tkey in self.titles or (pkey[1] and pkey in self.paths):
            return False
        self.titles.add(tkey)
        if pkey[1]:
            self.paths.add(pkey)
        return True


def merge_search_results(
    delta_hits: Iterable[DeltaSearchHit],
    zim_hits: Iterable[Any],
    *,
    limit: int = 8,
) -> list[OverlaySearchHit]:
    """Merge delta hits ahead of static ZIM hits with title/path deduplication."""
    limit = max(1, min(int(limit), 50))
    merged: list[OverlaySearchHit] = []
    distinct = _Distinct()
    for hit in delta_hits:
        if not distinct.accept(hit):
            continue
        merged.append(
            OverlaySearchHit(
                title=hit.title,
                path=hit.path,
                snippet=hit.snippet,
                library=hit.library,
                origin="delta",
                fetched_at=hit.fetched_at,
                updated_at=hit.updated_at,
                revid=hit.revid,
                url=hit.url,
                doc_id=hit.doc_id,
            )
        )
        if len(merged) >= limit:
            return merged

    for z in zim_hits:
        title = getattr(z, "title", None) if not isinstance(z, dict) else z.get("title", "")
        path = getattr(z, "path", None) if not isinstance(z, dict) else z.get("path", "")
        snippet = getattr(z, "snippet", None) if not isinstance(z, dict) else z.get("snippet", "")
        library = getattr(z, "library", None) if not isinstance(z, dict) else z.get("library", "")

        title_s = str(title or "")
        path_s = str(path or "")
        lib_s = str(library or "")
        if not title_s or not path_s or not distinct.add(lib_s, title_s, path_s):
            continue
        merged.append(
            OverlaySearchHit(
                title=title_s,
                path=path_s,
                snippet=str(snippet or ""),
                library=lib_s,
                origin="zim",
                fetched_at=infer_zim_date(lib_s),
            )
        )
        if len(merged) >= limit:
            break

    return merged


class OverlayClient:
    """Two-layer search & article reader: fresh `DeltaStore` over static `KiwixClient`."""

    def __init__(
        self,
        store: DeltaStore,
        kiwix_client: KiwixBackendProtocol | None = None,
        *,
        backfill_timeout: float | None = None,
        backfill_context: Callable[[float], ContextManager] = nullcontext,
    ) -> None:
        self.store = store
        self.kiwix_client = kiwix_client
        self.backfill_timeout = backfill_timeout
        self.backfill_context = backfill_context

    def list_delta_libraries(self) -> list[dict[str, Any]]:
        return self.store.list_delta_libraries()

    async def search_kiwix(
        self, query: str, library: str = "all", limit: int = 8,
    ) -> list[OverlaySearchHit]:
        return await self._search(query, library, limit, wiki=False)

    async def search_wikipedia(self, query: str, limit: int = 8) -> list[OverlaySearchHit]:
        return await self._search(query, "wikipedia_en", limit, wiki=True)

    async def _search(self, query: str, library: str, limit: int, *, wiki: bool) -> list[OverlaySearchHit]:
        if not query.strip():
            return []
        limit = max(1, min(int(limit), 50))
        try:
            delta_hits = self.store.search(query=query, library=library, limit=limit, accept=_Distinct().accept)
        except sqlite3.Error:
            if self.kiwix_client is None:
                raise
            delta_hits = []

        if self.kiwix_client is None or len(delta_hits) == limit:
            return merge_search_results(delta_hits, (), limit=limit)

        try:
            search_wiki = getattr(self.kiwix_client, "search_wikipedia", None)
            if wiki and callable(search_wiki):
                pending = search_wiki(query=query, limit=limit)
            else:
                pending = self.kiwix_client.search_kiwix(
                    query=query, library="wikipedia" if wiki else library, limit=limit,
                )
            if delta_hits and self.backfill_timeout is not None:
                # Let a backend divide the budget between discovery and search.
                with self.backfill_context(self.backfill_timeout):
                    zim_hits = await asyncio.wait_for(pending, timeout=self.backfill_timeout)
            else:
                zim_hits = await pending
        except Exception:
            if not delta_hits:
                raise
            zim_hits = []
        return merge_search_results(delta_hits, zim_hits, limit=limit)

    def _find(self, raw: str, library: str | None) -> DeltaDocument | None:
        try:
            doc = self.store.find_by_title_or_path(raw, library=library)
        except sqlite3.Error:
            if self.kiwix_client is None:
                raise
            doc = None
        if doc is None and raw.strip().startswith("/delta/"):
            raise LookupError("Local delta document missing or unavailable")
        return doc

    async def get_kiwix_article(
        self,
        title_or_path: str,
        library: str | None = None,
        section: str | None = None,
        max_chars: int = 12000,
    ) -> dict[str, Any]:
        doc = self._find(title_or_path, library=library)
        if doc is not None:
            return format_delta_article(doc, section=section, max_chars=max_chars)

        if self.kiwix_client is None:
            raise LookupError(f"Article {title_or_path!r} not found in delta store (no ZIM backend configured)")

        article = dict(
            await self.kiwix_client.get_kiwix_article(
                title_or_path=title_or_path,
                library=library,
                section=section,
                max_chars=max_chars,
            )
        )
        article.setdefault("origin", "zim")
        article.setdefault("fetched_at", infer_zim_date(str(article.get("library", ""))))
        return article

    async def get_wikipedia_article(
        self,
        title_or_path: str,
        section: str | None = None,
        max_chars: int = 12000,
        library: str | None = None,
    ) -> dict[str, Any]:
        raw = title_or_path.strip()
        delta_library = library
        if delta_library is None and not raw.startswith(("/content/", "/delta/")):
            delta_library = "wikipedia_en"
        doc = self._find(title_or_path, library=delta_library)
        if doc is not None:
            return format_delta_article(doc, section=section, max_chars=max_chars)

        if self.kiwix_client is None:
            raise LookupError(f"Article {title_or_path!r} not found in delta store (no ZIM backend configured)")

        get_wiki_fn = getattr(self.kiwix_client, "get_wikipedia_article", None)
        if callable(get_wiki_fn):
            article = dict(
                await get_wiki_fn(
                    title_or_path=title_or_path,
                    section=section,
                    max_chars=max_chars,
                    library=library,
                )
            )
        else:
            article = dict(
                await self.kiwix_client.get_kiwix_article(
                    title_or_path=title_or_path,
                    library=library,
                    section=section,
                    max_chars=max_chars,
                )
            )
        article.setdefault("origin", "zim")
        article.setdefault("fetched_at", infer_zim_date(str(article.get("library", ""))))
        return article
