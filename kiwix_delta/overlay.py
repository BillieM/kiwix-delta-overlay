"""Merged search and article lookup overlay: fresh delta.db ahead of static Kiwix ZIMs."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from typing import Any, Iterable, Protocol, Sequence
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
    return normalize_title(unquote(leaf))


def canonical_library(library: str) -> str:
    """Map concrete ZIM book IDs (e.g. `wikipedia_en_all_maxi_2026-08`) to stable family names."""
    low = (library or "").strip().lower()
    if not low:
        return ""
    low = _ZIM_DATE_RE.sub("", low)
    if low.startswith("wikipedia_en"):
        return "wikipedia_en"
    if low.startswith("archlinux"):
        return "archlinux"
    if low.startswith("developer.mozilla.org"):
        return "developer.mozilla.org"
    if low.startswith("zimgit-post-disaster"):
        return "zimgit-post-disaster"
    if low.startswith("libretexts.org_en_med"):
        return "libretexts.org_en_med"
    if low.startswith("medcoe.army.mil_en_borden"):
        return "medcoe.army.mil_en_borden"
    if low.startswith("3dprinting.stackexchange"):
        return "3dprinting.stackexchange"
    aliased = resolve_library_alias(low)
    return aliased or low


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


def _extract_markdown_sections(content: str) -> tuple[list[str], list[tuple[str, str]]]:
    sections: list[str] = []
    blocks: list[tuple[str, str]] = []
    current = "Lead"
    buf: list[str] = []

    for line in content.splitlines():
        m = re.match(r"^(#{2,5})\s+(.+?)\s*$", line)
        if m:
            if buf:
                blocks.append((current, "\n".join(buf).strip()))
                buf = []
            heading = m.group(2).strip()
            if len(m.group(1)) == 2:
                sections.append(heading)
            current = heading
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
    max_chars = max(500, min(int(max_chars), 50000))
    sections, blocks = _extract_markdown_sections(doc.content)

    if section:
        needle = section.strip().lower()
        filtered = [txt for sec, txt in blocks if needle in sec.lower() and txt]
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
        cut = body[:max_chars].rsplit("\n", 1)[0]
        if len(cut) < max_chars * 0.7:
            cut = body[:max_chars]
        body = cut.rstrip() + "\n\n...[truncated]"
        if sections:
            body += "\nAvailable sections: " + ", ".join(sections[:30])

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


def merge_search_results(
    delta_hits: Iterable[DeltaSearchHit],
    zim_hits: Iterable[Any],
    *,
    limit: int = 8,
) -> list[OverlaySearchHit]:
    """Merge delta hits ahead of static ZIM hits with title/path deduplication."""
    limit = max(1, min(int(limit), 50))
    merged: list[OverlaySearchHit] = []
    seen_title_keys: set[tuple[str, str]] = set()
    seen_path_keys: set[tuple[str, str]] = set()

    for hit in delta_hits:
        lib_family = canonical_library(hit.library)
        tkey = (lib_family, normalize_title(hit.title))
        pkey = (lib_family, normalize_path(hit.path))
        if tkey in seen_title_keys or (pkey[1] and pkey in seen_path_keys):
            continue
        seen_title_keys.add(tkey)
        if pkey[1]:
            seen_path_keys.add(pkey)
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
        lib_family = canonical_library(lib_s)
        tkey = (lib_family, normalize_title(title_s))
        pkey = (lib_family, normalize_path(path_s))

        if tkey in seen_title_keys or (pkey[1] and pkey in seen_path_keys):
            continue
        seen_title_keys.add(tkey)
        if pkey[1]:
            seen_path_keys.add(pkey)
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
    ) -> None:
        self.store = store
        self.kiwix_client = kiwix_client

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
            delta_hits = self.store.search(query=query, library=library, limit=limit)
        except sqlite3.Error:
            if self.kiwix_client is None:
                raise
            delta_hits = []

        # Count unique results, not raw FTS rows. A duplicate still needs backfill.
        if self.kiwix_client is None or len(delta_hits) >= limit:
            local = merge_search_results(delta_hits, (), limit=limit)
            if self.kiwix_client is None or len(local) == limit:
                return local

        try:
            search_wiki = getattr(self.kiwix_client, "search_wikipedia", None)
            if wiki and callable(search_wiki):
                zim_hits = await search_wiki(query=query, limit=limit)
            else:
                zim_hits = await self.kiwix_client.search_kiwix(
                    query=query, library="wikipedia" if wiki else library, limit=limit,
                )
        except LookupError:
            zim_hits = []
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
