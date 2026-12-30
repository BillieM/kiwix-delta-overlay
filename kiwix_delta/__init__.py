"""Incremental SQLite FTS5 delta overlay for immutable Kiwix ZIM libraries."""

from .fetchers import (
    HttpResponse,
    LocalDocsDeltaFetcher,
    SyncStats,
    WikipediaDeltaFetcher,
    extract_text_from_html,
)
from .overlay import (
    OverlayClient,
    OverlaySearchHit,
    canonical_library,
    infer_zim_date,
    normalize_path,
    normalize_title,
)
from .store import (
    DeltaDocument,
    DeltaSearchHit,
    DeltaStore,
    SyncState,
)

__all__ = [
    "DeltaDocument",
    "DeltaSearchHit",
    "DeltaStore",
    "HttpResponse",
    "LocalDocsDeltaFetcher",
    "OverlayClient",
    "OverlaySearchHit",
    "SyncState",
    "SyncStats",
    "WikipediaDeltaFetcher",
    "canonical_library",
    "extract_text_from_html",
    "infer_zim_date",
    "normalize_path",
    "normalize_title",
]

__version__ = "0.1.1"
