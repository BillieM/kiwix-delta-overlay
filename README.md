# Kiwix Delta

**Paired release 0.1.1** · [Download both wheels together](https://github.com/BillieM/kiwix-mcp-server/releases/tag/v0.1.1). For overlay search, install both in a fresh environment and switch them together. Older Delta builds can silently fall back to ZIM-only search. Keep a consistent database backup before opening an older index for writing.

Search new notes and selected Wikipedia updates alongside an existing Kiwix library. This unofficial Python tool keeps a separate SQLite FTS5 index and leaves the ZIM files untouched.

An example use case is an offline reference collection with a field guide that changes every week. Index the guide locally, update just the pages that changed, and use the optional [MCP server](https://github.com/BillieM/kiwix-mcp-server) to search both collections. Matching overlay documents appear first, with their origin and fetch date.

## Try it offline

Use Python 3.10 or newer with SQLite FTS5. Local directory scans require Linux or macOS. The CLI has no third-party runtime dependencies.

```sh
git clone https://github.com/BillieM/kiwix-delta-overlay.git kiwix-delta
cd kiwix-delta
python3 -m venv .venv
.venv/bin/python -m pip install .

demo=$(mktemp -d)
export KIWIX_DELTA_DB="$demo/index.db"
mkdir "$demo/notes"
printf '# Observatory\n\nThe telescope is stored in cabinet seven.\n' > "$demo/notes/guide.md"
.venv/bin/kiwix-delta sync-local "$demo/notes" --ext .md
.venv/bin/kiwix-delta search telescope --json
.venv/bin/kiwix-delta stats
```

Run the sync again to see the unchanged file skipped. Running `python3 -m kiwix_delta` from the checkout also works without installation.

### Offline wheel check

With both Git checkouts and the build and runtime packages already in the local uv cache, run the paired test from the MCP checkout with `tools/verify_offline.sh ../kiwix-delta-overlay`. Use `--install /absolute/new/environment` before the checkout argument to retain a verified environment. The standalone Delta source tests need only Python with SQLite FTS5.

### Read-only use

`search` and `stats` require an existing index. They return a nonzero status for a missing or unusable database. Create one with `init` or a sync command. In Python use `with DeltaStore(path, read_only=True) as store:` for the same reader. It does not initialize or migrate the database. SQLite can still use WAL and shared-memory sidecars and may need directory permissions for them. Keep these files together. An immutable snapshot would miss updates from active writers.

Search ties use update time and document ID. A custom library name matches its own collection. Known aliases and dated ZIM families also match their canonical names. Overlay ranking consumes distinct local matches before requesting any ZIM results. Direct callers can supply `OverlayClient(store, backend, backfill_timeout=2.0)` to limit additional waits when local matches exist.

## Updating a collection

- Choose a persistent location with `KIWIX_DELTA_DB` or `kiwix-delta --db PATH`. The default is `~/.local/share/kiwix-delta/delta.db`.
- For each directory use a distinct, stable source and library, for example `kiwix-delta sync-local ./guides --source field-guides --library guides --ext .md,.txt`. A sync treats the selected files as the complete current contents of that source. Reusing a source for another directory or narrowing the extension filter can mark previous documents deleted.
- Files over 2 MiB are skipped and any previously indexed version is removed from delta search. Local indexing ignores hidden files and symlinks. By default it can include configuration files such as JSON and YAML. Only index material you intend to expose to readers. The database contains text and local paths in plain form.
- Tombstones remove documents from delta search and lookup. The overlay can still return an older copy from a static ZIM. `kiwix-delta prune --older-than-days 30` removes old deletion records. Keep the original documents backed up independently.

## Optional Wikipedia updates

With network access, set an identifying user agent with your own contact details and run a targeted sync.

```sh
export KIWIX_DELTA_USER_AGENT='my-offline-library/1.0 (replace-with-your-contact)'
.venv/bin/kiwix-delta sync-wiki --lang en --titles 'Solar eclipse'
.venv/bin/kiwix-delta search eclipse --library wikipedia_en
```

Use `sync-wiki --watchlist FILE` for one title per line. The fetcher checks revision IDs and uses conditional HTTP requests. Transport interruptions, throttling or server failures stop the batch with a nonzero exit. Retry the same sync after service recovery. Empty bodies and conflicting revision metadata preserve the last usable version. Network failures or changes to upstream APIs can leave pages out of date. Overlay precedence is a ranking rule, not a guarantee that an article is newer than the ZIM version.

## Test

```sh
python3 -m unittest discover -s tests -v
```

The suite uses temporary indexes and simulated HTTP responses. No ZIM files, Wikipedia data or personal documents are bundled. Indexed material retains its own licensing and attribution requirements.

## License

[MIT](LICENSE) © 2026 BillieM. This independent project is not affiliated with the Kiwix team.

### Synthetic rollback check

From a trusted Git checkout, run `python3 -I tools/check_compatibility.py 5ab8c7f HEAD`. This creates an index with the older code in a temporary directory, verifies that the candidate reader leaves the database digest unchanged, writes an update and an insert, then opens the result with the previous code. It requires no existing database. The first writable open of a pre-audit index adds the audit's `fts_rowid` mapping and checkpoint index. Readers skip migration. The check exercises a rollback writer followed by new writes and deletion on return. A legacy writer can leave stale IDs. The reconciled writer checks ownership on changes, without bulk repair of existing orphan rows. Keep an untouched pre-migration copy if you need the exact old schema and contents. Avoid mixing writer versions. Switching back to older code does not undo document sync operations.
