# Kiwix Delta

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

Use `sync-wiki --watchlist FILE` for one title per line. The fetcher checks revision IDs and uses conditional HTTP requests. Network failures or changes to upstream APIs can leave pages out of date. Overlay precedence is a ranking rule, not a guarantee that an article is newer than the ZIM version.

## Test

```sh
python3 -m unittest discover -s tests -v
```

The suite uses temporary indexes and simulated HTTP responses. No ZIM files, Wikipedia data or personal documents are bundled. Indexed material retains its own licensing and attribution requirements.

## License

[MIT](LICENSE) © 2026 BillieM. This independent project is not affiliated with the Kiwix team.
