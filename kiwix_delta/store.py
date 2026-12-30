"""SQLite FTS5 incremental document store for kiwix-delta."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import lru_cache, wraps
from pathlib import Path
from threading import RLock
from typing import Any, Callable
from urllib.parse import unquote

DEFAULT_DB_PATH = Path.home() / ".local" / "share" / "kiwix-delta" / "delta.db"

# Keep domain membership in sync with kiwix_mcp.client.
_LIBRARY_GROUPS = {
    "medical": [
        "mdwiki", "medlineplus", "nhs.uk_en_medicines", "libretexts.org_en_med",
        "wwwnc.cdc.gov", "medicalsciences.stackexchange", "irp.fas.org_en_military-medicine",
    ],
    "repair": [
        "mechanics.stackexchange", "ifixit", "diy.stackexchange", "electronics.stackexchange",
        "engineering.stackexchange",
    ],
    "survival": [
        "ready.gov", "cd3wdproject", "energypedia", "appropedia",
        "outdoors.stackexchange", "ham.stackexchange", "gardening.stackexchange",
        "cooking.stackexchange", "based.cooking", "foss.cooking", "armypubs",
    ],
    "coding": [
        "stackoverflow", "superuser", "askubuntu", "serverfault", "unix.stackexchange",
        "archlinux", "mankier", "openwrt", "developer.mozilla", "devdocs_",
        "security.stackexchange", "networkengineering.stackexchange", "dba.stackexchange",
        "raspberrypi.stackexchange", "arduino.stackexchange", "robotics.stackexchange",
        "devhints", "cheatography",
    ],
    "science": [
        "libretexts.org_en_", "physics.stackexchange", "chemistry.stackexchange",
        "biology.stackexchange", "math.stackexchange", "earthscience.stackexchange",
        "astronomy.stackexchange", "gis.stackexchange", "wikispecies", "wikibooks", "wikiversity",
    ],
    "general": [
        "wikipedia_en", "wikivoyage", "wikisource", "law.stackexchange",
        "history.stackexchange", "money.stackexchange",
    ],
}

_LARGE_ARCHIVES = ("stackoverflow", "gutenberg", "survivorlibrary", "khanacademy")
_LIBRARY_ALIASES: dict[str, str] = {
    **{prefix.split(".")[0]: prefix for group in _LIBRARY_GROUPS.values()
       for prefix in group if prefix.endswith(".stackexchange")},
    "bicycles": "bicycles.stackexchange",
    "woodworking": "woodworking.stackexchange",
    "3dprinting": "3dprinting.stackexchange",
    "pets": "pets.stackexchange",
    **{name: name for name in (
        *_LARGE_ARCHIVES, "ifixit", "mdwiki", "medlineplus", "energypedia", "appropedia",
        "mankier", "openwrt", "superuser", "askubuntu", "serverfault", "armypubs",
        "wikispecies", "wikiversity", "wikivoyage", "wikiquote", "wiktionary", "wikisource",
        "wikibooks", "cheatography", "devhints", "based.cooking", "foss.cooking",
    )},
    "nhs": "nhs.uk_en_medicines",
    "cdc": "wwwnc.cdc.gov",
    "ready": "ready.gov",
    "cd3wd": "cd3wdproject",
    "lowtech": "solar.lowtechmagazine",
    "usda": "usda-2015",
    "food": "zimgit-food-preparation",
    "python": "devdocs_en_python",
    "rust": "devdocs_en_rust",
    "wiki": "wikipedia_en",
    "wikipedia": "wikipedia_en",
    "archwiki": "archlinux",
    "arch": "archlinux",
    "mdn": "developer.mozilla.org",
    "osm": "openstreetmap",
    "openstreetmap": "openstreetmap",
    "disaster": "zimgit-post-disaster",
    "post-disaster": "zimgit-post-disaster",
    "medicine": "libretexts.org_en_med",
    "borden": "medcoe.army.mil_en_borden",
    "military-med": "irp.fas.org_en_military-medicine",
    "3dprint": "3dprinting.stackexchange",
    "3d-printing": "3dprinting.stackexchange",
}

_CANONICAL_FAMILIES = tuple(sorted(set(_LIBRARY_ALIASES.values()), key=len, reverse=True))

_REQUIRED_SCHEMA_OBJECTS = frozenset({
    "documents",
    "documents_fts",
    "sync_state",
    "idx_documents_source_deleted",
    "idx_documents_library_deleted",
    "idx_documents_norm_title_deleted",
    "idx_documents_path_deleted",
    "idx_sync_state_doc",
    "idx_sync_state_source",
})


def _matches_alias_family(book_id: str, family: str) -> bool:
    name = book_id.lower()
    if name == family or name.startswith(family + "_") or name.startswith(family + "."):
        return True
    needle = "." + family
    start = 0
    while True:
        idx = name.find(needle, start)
        if idx == -1:
            return False
        end = idx + len(needle)
        if end == len(name) or name[end] in ("_", "."):
            return True
        start = idx + 1


def _matches_family(book_id: str, family: str) -> bool:
    # Some website IDs include a subdomain (e.g. www.ready.gov).
    # Do not let networkengineering match engineering, or math match mathoverflow.
    name = book_id.lower()
    return name.startswith(family) or "." + family in name


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS documents (
    doc_id TEXT PRIMARY KEY,
    fts_rowid INTEGER,
    source_id TEXT NOT NULL,
    library TEXT NOT NULL,
    title TEXT NOT NULL,
    normalized_title TEXT NOT NULL,
    path TEXT NOT NULL,
    url TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    revid TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    deleted_at TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_documents_source_deleted
    ON documents(source_id, deleted);

CREATE INDEX IF NOT EXISTS idx_documents_library_deleted
    ON documents(library, deleted);

CREATE INDEX IF NOT EXISTS idx_documents_norm_title_deleted
    ON documents(normalized_title, deleted);

CREATE INDEX IF NOT EXISTS idx_documents_path_deleted
    ON documents(path, deleted);

CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts USING fts5(
    doc_id UNINDEXED,
    library UNINDEXED,
    title,
    summary,
    content,
    tokenize='porter unicode61'
);

CREATE TABLE IF NOT EXISTS sync_state (
    source_id TEXT NOT NULL,
    item_key TEXT NOT NULL,
    doc_id TEXT NOT NULL DEFAULT '',
    etag TEXT NOT NULL DEFAULT '',
    last_modified TEXT NOT NULL DEFAULT '',
    revid TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL DEFAULT '',
    mtime_ns INTEGER,
    size_bytes INTEGER,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (source_id, item_key)
);

CREATE INDEX IF NOT EXISTS idx_sync_state_doc ON sync_state(doc_id);

CREATE INDEX IF NOT EXISTS idx_sync_state_source
    ON sync_state(source_id);
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_lookup_title(title: str) -> str:
    cleaned = title.replace("_", " ")
    cleaned = re.sub(r"\s+", " ", cleaned).strip().lower()
    return cleaned


_ZIM_DATE_SUFFIX_RE = re.compile(r"_(20\d{2}-\d{2}(?:-\d{2})?)$")


def resolve_library_alias(library: str | None) -> str | None:
    if not library:
        return None
    # The FTS filter calls this once per matching row. Only retain short
    # selectors and book IDs, never an unbounded collection of caller input.
    raw = library.strip().lower()
    return _cached_alias(raw) if len(raw) <= 256 else _resolve_alias(raw)


def _resolve_alias(raw: str) -> str | None:
    if raw in ("", "all", "*"):
        return None
    base = _ZIM_DATE_SUFFIX_RE.sub("", raw)
    wiki = re.fullmatch(r"(wikipedia_[a-z]{2,3}(?:-[a-z]+)*)(?:_.*)?", base)
    if wiki:
        return wiki.group(1)
    if base in _LIBRARY_GROUPS:
        return base
    if base in _LIBRARY_ALIASES:
        return _LIBRARY_ALIASES[base]
    for family in _CANONICAL_FAMILIES:
        if _matches_alias_family(base, family):
            return family
    return base


_cached_alias = lru_cache(maxsize=256)(_resolve_alias)


def matches_library(library: str, requested: str | None) -> bool:
    if not isinstance(library, str):
        return False
    key = resolve_library_alias(requested)
    if key is None:
        return True
    canonical = resolve_library_alias(library)
    if canonical == key:
        return True
    return any(_matches_family(canonical or "", prefix) for prefix in _LIBRARY_GROUPS.get(key, ()))


# TEXT affinity still accepts BLOBs. Filter malformed rows before formatting
# so they cannot displace a readable result or break JSON output.
_DOC_FIELDS = ("doc_id", "source_id", "library", "title", "normalized_title", "path", "url",
               "content", "summary", "revid", "sha256", "updated_at", "fetched_at")
_VALID_DOC = " AND ".join(f"typeof(d.{name}) = 'text'" for name in _DOC_FIELDS)
_VALID_DOC += " AND d.title != '' AND d.path != '' AND d.library != ''"


def _tokenize_fts_query(query: str) -> list[str]:
    # Extract alphanumeric/underscore/apostrophe tokens safely for FTS5 MATCH.
    return re.findall(r"[^\W_]+(?:['_]\w+)*", query)


def _build_fts_match(query: str, *, use_or: bool = False) -> str:
    tokens = _tokenize_fts_query(query)
    if not tokens:
        return ""
    joiner = " OR " if use_or else " "
    parts: list[str] = []
    for tok in tokens:
        escaped = tok.replace('"', '""')
        parts.append(f'"{escaped}"')
    return joiner.join(parts)


@dataclass(frozen=True)
class DeltaDocument:
    doc_id: str
    source_id: str
    library: str
    title: str
    normalized_title: str
    path: str
    url: str
    content: str
    summary: str
    revid: str
    sha256: str
    updated_at: str
    fetched_at: str
    deleted: bool = False
    deleted_at: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "doc_id": self.doc_id,
            "source_id": self.source_id,
            "library": self.library,
            "title": self.title,
            "path": self.path,
            "url": self.url,
            "summary": self.summary,
            "content": self.content,
            "revid": self.revid,
            "sha256": self.sha256,
            "updated_at": self.updated_at,
            "fetched_at": self.fetched_at,
            "deleted": self.deleted,
            "deleted_at": self.deleted_at,
            "source": "delta",
            "origin": "delta",
            "metadata": self.metadata,
        }


@dataclass(frozen=True)
class DeltaSearchHit:
    doc_id: str
    title: str
    path: str
    library: str
    snippet: str
    score: float
    updated_at: str
    fetched_at: str
    revid: str = ""
    url: str = ""
    source: str = "delta"

    @property
    def origin(self) -> str:
        return self.source

    def to_dict(self) -> dict[str, Any]:
        return {
            "doc_id": self.doc_id,
            "title": self.title,
            "path": self.path,
            "library": self.library,
            "snippet": self.snippet,
            "score": self.score,
            "source": self.source,
            "origin": self.source,
            "updated_at": self.updated_at,
            "fetched_at": self.fetched_at,
            "revid": self.revid,
            "url": self.url,
        }


@dataclass(frozen=True)
class SyncState:
    source_id: str
    item_key: str
    doc_id: str
    etag: str
    last_modified: str
    revid: str
    sha256: str
    mtime_ns: int | None
    size_bytes: int | None
    fetched_at: str


def _serialized(method):
    """One operation per shared connection, including nested checkpoint reads."""
    @wraps(method)
    def run(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return run


class DeltaStore:
    """SQLite FTS5 store backing the kiwix-delta overlay."""

    def __init__(self, db_path: str | Path | None = None, *, read_only: bool = False) -> None:
        resolved = Path(db_path or os.environ.get("KIWIX_DELTA_DB") or DEFAULT_DB_PATH).expanduser()
        self.db_path = resolved
        self._lock = RLock()
        if read_only:
            # URI quoting matters for literal '?' and '#' in filenames. Keep WAL
            # visibility for concurrent syncs, so do not assume an immutable DB.
            self._conn = sqlite3.connect(resolved.absolute().as_uri() + "?mode=ro", uri=True,
                                         timeout=0.05, check_same_thread=False)
        else:
            if str(resolved) != ":memory:":
                resolved.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(resolved), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.create_function("matches_library", 2, matches_library, deterministic=True)
        try:
            if read_only:
                self._conn.execute("PRAGMA query_only=ON")
                self._conn.execute(f"SELECT {', '.join(_DOC_FIELDS)}, deleted, deleted_at, metadata_json "
                                   "FROM documents LIMIT 0")
                self._conn.execute("SELECT doc_id, library, title, summary, content FROM documents_fts LIMIT 0")
            else:
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
                self._conn.execute("PRAGMA busy_timeout=5000")
                self._conn.execute("PRAGMA foreign_keys=ON")
                self.init_schema()
        except Exception:
            self._conn.close()
            raise

    @_serialized
    def init_schema(self) -> None:
        existing_objects = {
            r["name"]
            for r in self._conn.execute("SELECT name FROM sqlite_master WHERE type IN ('table', 'index')")
        }
        if _REQUIRED_SCHEMA_OBJECTS.issubset(existing_objects):
            columns = {r["name"] for r in self._conn.execute("PRAGMA table_info(documents)")}
            if "fts_rowid" in columns:
                return
        with self._conn:
            self._conn.executescript(_SCHEMA_SQL)
            # Legacy FTS IDs were allocated independently on every rewrite.
            # Persist the mapping so VACUUM can renumber documents safely.
            self._conn.execute("BEGIN IMMEDIATE")
            if "fts_rowid" not in {r["name"] for r in self._conn.execute("PRAGMA table_info(documents)")}:
                self._conn.execute("ALTER TABLE documents ADD COLUMN fts_rowid INTEGER")
                self._conn.executemany(
                    "UPDATE documents SET fts_rowid = ? WHERE doc_id = ?",
                    self._conn.execute("SELECT rowid, doc_id FROM documents_fts"),
                )

    @_serialized
    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> DeltaStore:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @staticmethod
    def _row_to_doc(row: sqlite3.Row) -> DeltaDocument:
        try:
            meta = json.loads(row["metadata_json"] or "{}")
            if not isinstance(meta, dict):
                meta = {}
        except (ValueError, TypeError, RecursionError):
            meta = {}
        return DeltaDocument(
            doc_id=row["doc_id"],
            source_id=row["source_id"],
            library=row["library"],
            title=row["title"],
            normalized_title=row["normalized_title"],
            path=row["path"],
            url=row["url"],
            content=row["content"],
            summary=row["summary"],
            revid=row["revid"],
            sha256=row["sha256"],
            updated_at=row["updated_at"],
            fetched_at=row["fetched_at"],
            deleted=bool(row["deleted"]),
            deleted_at=row["deleted_at"],
            metadata=meta,
        )

    @staticmethod
    def _row_to_sync_state(row: sqlite3.Row) -> SyncState:
        return SyncState(
            source_id=row["source_id"],
            item_key=row["item_key"],
            doc_id=row["doc_id"],
            etag=row["etag"],
            last_modified=row["last_modified"],
            revid=row["revid"],
            sha256=row["sha256"],
            mtime_ns=row["mtime_ns"],
            size_bytes=row["size_bytes"],
            fetched_at=row["fetched_at"],
        )

    @_serialized
    def get_sync_state(self, source_id: str, item_key: str) -> SyncState | None:
        row = self._conn.execute(
            "SELECT * FROM sync_state WHERE source_id = ? AND item_key = ?",
            (source_id, item_key),
        ).fetchone()
        return self._row_to_sync_state(row) if row else None

    @_serialized
    def list_sync_state(self, source_id: str) -> dict[str, SyncState]:
        rows = self._conn.execute(
            "SELECT * FROM sync_state WHERE source_id = ?",
            (source_id,),
        ).fetchall()
        return {r["item_key"]: self._row_to_sync_state(r) for r in rows}

    @_serialized
    def touch_sync_state(
        self,
        source_id: str,
        item_key: str,
        *,
        doc_id: str = "",
        etag: str | None = None,
        last_modified: str | None = None,
        revid: str | None = None,
        sha256: str | None = None,
        mtime_ns: int | None = None,
        size_bytes: int | None = None,
        fetched_at: str | None = None,
    ) -> None:
        """Update sync checkpoint metadata without rewriting document body or FTS5 index."""
        now = fetched_at or utc_now_iso()
        existing = self.get_sync_state(source_id, item_key)
        with self._conn:
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO sync_state (
                        source_id, item_key, doc_id, etag, last_modified,
                        revid, sha256, mtime_ns, size_bytes, fetched_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        source_id,
                        item_key,
                        doc_id,
                        etag or "",
                        last_modified or "",
                        revid or "",
                        sha256 or "",
                        mtime_ns,
                        size_bytes,
                        now,
                    ),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE sync_state
                    SET doc_id = ?, etag = ?, last_modified = ?, revid = ?,
                        sha256 = ?, mtime_ns = ?, size_bytes = ?, fetched_at = ?
                    WHERE source_id = ? AND item_key = ?
                    """,
                    (
                        doc_id or existing.doc_id,
                        existing.etag if etag is None else etag,
                        existing.last_modified if last_modified is None else last_modified,
                        existing.revid if revid is None else revid,
                        existing.sha256 if sha256 is None else sha256,
                        existing.mtime_ns if mtime_ns is None else mtime_ns,
                        existing.size_bytes if size_bytes is None else size_bytes,
                        now,
                        source_id,
                        item_key,
                    ),
                )

    def _check_fts_owner(self, doc_id: str) -> None:
        # A legacy writer can reallocate the FTS row without updating
        # documents.fts_rowid. Never replace or delete another document's row.
        # Called inside the write transaction, before changing the document.
        stale = self._conn.execute(
            """SELECT 1 FROM documents d WHERE d.doc_id = ?
               AND (d.fts_rowid IS NOT NULL OR d.deleted = 0)
               AND NOT EXISTS (SELECT 1 FROM documents_fts f
                               WHERE f.rowid = d.fts_rowid AND f.doc_id = d.doc_id)""",
            (doc_id,),
        ).fetchone()
        if stale:
            # Only inconsistent legacy mappings require a scan of UNINDEXED doc_id.
            self._conn.execute("DELETE FROM documents_fts WHERE doc_id = ?", (doc_id,))
            self._conn.execute("UPDATE documents SET fts_rowid = NULL WHERE doc_id = ?", (doc_id,))

    @_serialized
    def upsert_document(
        self,
        *,
        doc_id: str,
        source_id: str,
        library: str,
        title: str,
        path: str,
        content: str,
        summary: str = "",
        url: str = "",
        revid: str = "",
        sha256: str | None = None,
        updated_at: str | None = None,
        fetched_at: str | None = None,
        metadata: dict[str, Any] | None = None,
        item_key: str | None = None,
        etag: str = "",
        last_modified: str = "",
        mtime_ns: int | None = None,
        size_bytes: int | None = None,
    ) -> tuple[bool, DeltaDocument]:
        """Insert or update a document ONLY when its content/revision/metadata changed.

        Returns `(changed, document)`. Unchanged active documents skip rewriting
        both `documents` and `documents_fts`.
        """
        now = fetched_at or utc_now_iso()
        upd = updated_at or now
        digest = sha256 or sha256_text(content)
        norm_title = normalize_lookup_title(title)
        meta_dict = dict(metadata or {})
        meta_json = json.dumps(meta_dict, ensure_ascii=False, sort_keys=True)
        key = item_key or doc_id

        existing = self.get(doc_id, include_deleted=True)
        if (
            existing is not None
            and not existing.deleted
            and existing.source_id == source_id
            and existing.metadata == meta_dict
            and existing.sha256 == digest
            and existing.title == title
            and existing.library == library
            and existing.path == path
            and existing.url == url
            and existing.summary == summary
            and (not revid or existing.revid == revid)
        ):
            # Content unchanged: refresh sync_state only if checkpoint fields differ.
            state = self.get_sync_state(source_id, key)
            if (
                state is None
                or state.doc_id != doc_id
                or state.sha256 != digest
                or state.etag != etag
                or state.last_modified != last_modified
                or state.revid != (revid or existing.revid)
                or state.mtime_ns != mtime_ns
                or state.size_bytes != size_bytes
            ):
                self.touch_sync_state(
                    source_id,
                    key,
                    doc_id=doc_id,
                    etag=etag,
                    last_modified=last_modified,
                    revid=revid or existing.revid,
                    sha256=digest,
                    mtime_ns=mtime_ns,
                    size_bytes=size_bytes,
                    fetched_at=now,
                )
            return False, existing

        with self._conn:
            if not self._conn.in_transaction:
                self._conn.execute("BEGIN IMMEDIATE")
            self._check_fts_owner(doc_id)
            self._conn.execute(
                """
                INSERT INTO documents (
                    doc_id, source_id, library, title, normalized_title,
                    path, url, content, summary, revid, sha256,
                    updated_at, fetched_at, deleted, deleted_at, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?)
                ON CONFLICT(doc_id) DO UPDATE SET
                    source_id = excluded.source_id,
                    library = excluded.library,
                    title = excluded.title,
                    normalized_title = excluded.normalized_title,
                    path = excluded.path,
                    url = excluded.url,
                    content = excluded.content,
                    summary = excluded.summary,
                    revid = excluded.revid,
                    sha256 = excluded.sha256,
                    updated_at = excluded.updated_at,
                    fetched_at = excluded.fetched_at,
                    deleted = 0,
                    deleted_at = NULL,
                    metadata_json = excluded.metadata_json
                """,
                (
                    doc_id,
                    source_id,
                    library,
                    title,
                    norm_title,
                    path,
                    url,
                    content,
                    summary,
                    revid,
                    digest,
                    upd,
                    now,
                    meta_json,
                ),
            )
            cursor = self._conn.execute(
                """
                INSERT OR REPLACE INTO documents_fts (rowid, doc_id, library, title, summary, content)
                SELECT fts_rowid, doc_id, library, title, summary, content
                FROM documents WHERE doc_id = ?
                """,
                (doc_id,),
            )
            self._conn.execute(
                "UPDATE documents SET fts_rowid = ? WHERE doc_id = ? AND (fts_rowid IS NULL OR fts_rowid != ?)",
                (cursor.lastrowid, doc_id, cursor.lastrowid),
            )
            self._conn.execute(
                """
                INSERT INTO sync_state (
                    source_id, item_key, doc_id, etag, last_modified,
                    revid, sha256, mtime_ns, size_bytes, fetched_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_id, item_key) DO UPDATE SET
                    doc_id = excluded.doc_id,
                    etag = excluded.etag,
                    last_modified = excluded.last_modified,
                    revid = excluded.revid,
                    sha256 = excluded.sha256,
                    mtime_ns = excluded.mtime_ns,
                    size_bytes = excluded.size_bytes,
                    fetched_at = excluded.fetched_at
                """,
                (
                    source_id,
                    key,
                    doc_id,
                    etag,
                    last_modified,
                    revid,
                    digest,
                    mtime_ns,
                    size_bytes,
                    now,
                ),
            )

        doc = self.get(doc_id, include_deleted=False)
        assert doc is not None
        return True, doc

    @_serialized
    def mark_deleted(
        self,
        doc_id: str,
        *,
        source_id: str | None = None,
        item_key: str | None = None,
        deleted_at: str | None = None,
    ) -> bool:
        """Record a deletion tombstone and evict the document from FTS5."""
        ts = deleted_at or utc_now_iso()
        with self._conn:
            if source_id and item_key:
                self._conn.execute(
                    "DELETE FROM sync_state WHERE source_id = ? AND item_key = ? AND doc_id = ?",
                    (source_id, item_key, doc_id),
                )
                if self._conn.execute("SELECT 1 FROM sync_state WHERE doc_id = ?", (doc_id,)).fetchone():
                    return False
            else:
                self._conn.execute("DELETE FROM sync_state WHERE doc_id = ?", (doc_id,))
            self._check_fts_owner(doc_id)
            self._conn.execute(
                "DELETE FROM documents_fts WHERE rowid = (SELECT fts_rowid FROM documents WHERE doc_id = ?)",
                (doc_id,),
            )
            cur = self._conn.execute(
                """
                UPDATE documents
                SET deleted = 1, deleted_at = ?, fetched_at = ?, fts_rowid = NULL
                WHERE doc_id = ? AND deleted = 0
                """,
                (ts, ts, doc_id),
            )
        return cur.rowcount > 0

    @_serialized
    def get(self, doc_id: str, *, include_deleted: bool = False) -> DeltaDocument | None:
        sql = "SELECT * FROM documents WHERE doc_id = ?"
        if not include_deleted:
            sql += " AND deleted = 0"
        row = self._conn.execute(sql, (doc_id,)).fetchone()
        return self._row_to_doc(row) if row else None

    @_serialized
    def matches_local_document(self, doc_id: str, library: str, url: str, digest: str) -> bool:
        """Check the sync checkpoint without loading the document body."""
        return self._conn.execute(
            """SELECT 1 FROM documents WHERE doc_id = ? AND deleted = 0
               AND library = ? AND url = ? AND sha256 = ?""",
            (doc_id, library, url, digest),
        ).fetchone() is not None

    @_serialized
    def find_by_title_or_path(
        self,
        title_or_path: str,
        library: str | None = None,
    ) -> DeltaDocument | None:
        """Look up an active delta document by doc_id, path, or normalized title."""
        raw = title_or_path.strip()
        if not raw:
            return None

        candidate_title = raw
        if raw.startswith("/content/"):
            parts = raw[len("/content/"):].split("/", 1)
            if len(parts) != 2 or not all(parts):
                return None
            library = parts[0]
            candidate_title = unquote(parts[1]).removeprefix("A/")

        clause = ""
        params = []
        if resolve_library_alias(library):
            clause = "AND matches_library(d.library, ?)"
            params.append(library.strip())

        row = self._conn.execute(
            f"""SELECT * FROM documents d WHERE (doc_id = ? OR path = ?) AND deleted = 0
                {clause} AND {_VALID_DOC}
                ORDER BY (doc_id = ?) DESC, updated_at DESC, doc_id LIMIT 1""",
            (raw, raw, *params, raw),
        ).fetchone()
        if row:
            return self._row_to_doc(row)
        if raw.startswith("/delta/"):
            return None

        row = self._conn.execute(
            f"""SELECT * FROM documents d WHERE normalized_title = ? AND deleted = 0
                {clause} AND {_VALID_DOC}
                ORDER BY updated_at DESC, doc_id LIMIT 1""",
            (normalize_lookup_title(candidate_title), *params),
        ).fetchone()
        return self._row_to_doc(row) if row else None

    @_serialized
    def list_delta_libraries(self) -> list[dict[str, Any]]:
        return [
            {"id": name, "name": name, "count": count, "source": "delta"}
            for name, count in sorted(self.list_libraries().items())
        ]

    @_serialized
    def search(
        self,
        query: str,
        library: str | None = None,
        limit: int = 8,
        *,
        accept: Callable[[DeltaSearchHit], bool] | None = None,
    ) -> list[DeltaSearchHit]:
        """Full-text BM25 search across active delta documents."""
        q = query.strip()
        if not q:
            return []
        limit = max(1, min(int(limit), 50))
        match_expr = _build_fts_match(q, use_or=False)
        if not match_expr:
            return []

        requested = library.strip() if resolve_library_alias(library) else None
        hits = self._run_fts_query(match_expr, requested, limit, accept)
        if not hits and " " in match_expr:
            # Soft fallback to OR if strict AND returned no hits
            or_expr = _build_fts_match(q, use_or=True)
            hits = self._run_fts_query(or_expr, requested, limit, accept)
        return hits

    def _run_fts_query(
        self,
        match_expr: str,
        lib_filter: str | None,
        limit: int,
        accept: Callable[[DeltaSearchHit], bool] | None,
    ) -> list[DeltaSearchHit]:
        params: list[Any] = [match_expr]
        lib_clause = ""
        if lib_filter:
            lib_clause = "AND matches_library(d.library, ?)"
            params.append(lib_filter)

        # FTS5 snippet() can be expensive for long, repetitive documents.
        # Rank lightweight IDs first. Reapply MATCH by rowid to give snippet
        # the same match context only for the selected page.
        sql = f"""
            WITH winners AS (
                SELECT documents_fts.rowid AS rid, d.doc_id,
                       bm25(documents_fts, 0.0, 0.0, 10.0, 3.0, 1.0) AS score
                FROM documents_fts
                JOIN documents d ON d.doc_id = documents_fts.doc_id
                WHERE documents_fts MATCH ? AND d.deleted = 0 {lib_clause}
                ORDER BY score, d.updated_at DESC, d.doc_id, rid
                LIMIT ? OFFSET ?
            )
            SELECT d.doc_id, d.title, d.path, d.library, d.summary, d.updated_at,
                   d.fetched_at, d.revid, d.url, w.score AS rank,
                   ({_VALID_DOC} AND d.title = documents_fts.title
                    AND d.library = documents_fts.library AND d.summary = documents_fts.summary
                    AND d.content = documents_fts.content) AS valid,
                   snippet(documents_fts, 4, '[', ']', '...', 24) AS content_snippet
            FROM winners w
            JOIN documents d ON d.doc_id = w.doc_id
            JOIN documents_fts ON documents_fts.rowid = w.rid
            WHERE documents_fts MATCH ?
            ORDER BY w.score, d.updated_at DESC, d.doc_id, w.rid
        """
        results: list[DeltaSearchHit] = []

        def candidates():
            # Duplicates and unreadable rows need more candidates. Grow pages
            # gradually instead of generating snippets for every remaining hit.
            offset, size = 0, limit
            while True:
                count = 0
                for row in self._conn.execute(sql, (*params, size, offset, match_expr)):
                    count += 1
                    yield row
                if count < size:
                    return
                offset += size
                size *= 2

        for r in candidates():
            if not r["valid"] or not isinstance(r["content_snippet"], (str, type(None))):
                continue
            snippet = (r["content_snippet"] or r["summary"] or "").strip()
            snippet = re.sub(r"\s+", " ", snippet)
            hit = DeltaSearchHit(
                doc_id=r["doc_id"],
                title=r["title"],
                path=r["path"],
                library=r["library"],
                snippet=snippet,
                score=float(-r["rank"]),  # Higher is better
                updated_at=r["updated_at"],
                fetched_at=r["fetched_at"],
                revid=r["revid"],
                url=r["url"],
                source="delta",
            )
            if accept is None or accept(hit):
                results.append(hit)
                if len(results) == limit:
                    break
        return results

    @_serialized
    def prune(self, *, older_than_days: int = 30, vacuum: bool = False) -> dict[str, int]:
        """Permanently purge tombstoned documents older than `older_than_days`."""
        days = max(0, int(older_than_days))
        with self._conn:
            if days == 0:
                cur = self._conn.execute("DELETE FROM documents WHERE deleted = 1")
            else:
                cutoff = (
                    (datetime.now(timezone.utc) - timedelta(days=days))
                    .replace(microsecond=0)
                    .isoformat()
                    .replace("+00:00", "Z")
                )
                cur = self._conn.execute(
                    "DELETE FROM documents WHERE deleted = 1 AND COALESCE(deleted_at, fetched_at) <= ?",
                    (cutoff,),
                )
            purged = cur.rowcount
            self._conn.execute("INSERT INTO documents_fts(documents_fts) VALUES('optimize')")

        if vacuum and str(self.db_path) != ":memory:":
            self._conn.execute("VACUUM")
        return {"purged_tombstones": purged}

    @_serialized
    def list_libraries(self) -> dict[str, int]:
        """Count active documents by library without reading the FTS index."""
        return dict(self._conn.execute(
            """SELECT library, COUNT(*) AS cnt FROM documents
               WHERE deleted = 0 AND typeof(library) = 'text' AND library != ''
               GROUP BY library ORDER BY cnt DESC, library"""
        ))

    @_serialized
    def stats(self) -> dict[str, Any]:
        active = self._conn.execute("SELECT COUNT(*) FROM documents WHERE deleted = 0").fetchone()[0]
        tombstones = self._conn.execute("SELECT COUNT(*) FROM documents WHERE deleted = 1").fetchone()[0]
        sync_entries = self._conn.execute("SELECT COUNT(*) FROM sync_state").fetchone()[0]
        fts_rows = self._conn.execute("SELECT COUNT(*) FROM documents_fts").fetchone()[0]
        latest = self._conn.execute("SELECT MAX(fetched_at) FROM documents").fetchone()[0] or ""

        by_library = self.list_libraries()
        by_source = {
            r["source_id"]: r["cnt"]
            for r in self._conn.execute(
                "SELECT source_id, COUNT(*) AS cnt FROM documents WHERE deleted = 0 GROUP BY source_id ORDER BY cnt DESC, source_id"
            ).fetchall()
        }

        db_bytes = 0
        if str(self.db_path) != ":memory:" and self.db_path.exists():
            db_bytes = self.db_path.stat().st_size

        return {
            "db_path": str(self.db_path),
            "db_bytes": db_bytes,
            "active_documents": active,
            "tombstones": tombstones,
            "fts_indexed": fts_rows,
            "sync_state_entries": sync_entries,
            "latest_fetched_at": latest,
            "by_library": by_library,
            "by_source": by_source,
        }
