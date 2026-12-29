"""Round-trip a disposable index between two committed Delta revisions, offline."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile


def check(root, db, action):
    # Explicitly select one extracted, trusted revision, even if Delta is installed.
    sys.path.insert(0, str(root))
    from kiwix_delta import DeltaStore

    if action == "read":
        before = hashlib.sha256(db.read_bytes()).digest()
        with DeltaStore(db, read_only=True) as reader:
            assert reader.search("orbit")[0].title == "Telescope"
            assert reader.find_by_title_or_path("/delta/local/a").content == "orbit"
        assert hashlib.sha256(db.read_bytes()).digest() == before
        return

    with DeltaStore(db) as store:
        def save(key, title, body):
            store.upsert_document(doc_id=key, source_id="synthetic", library="local", title=title,
                                  path=f"/delta/local/{key}", content=body)
        if action == "seed":
            save("a", "Telescope", "orbit")
        elif action == "update":
            save("a", "Telescope", "galaxy")
            save("b", "Atlas", "galaxy")
        elif action == "rollback":
            assert len(store.search("galaxy")) == 2
            assert not store.search("orbit")
            assert store.find_by_title_or_path("/delta/local/a").content == "galaxy"
            assert store.stats()["fts_indexed"] == 2
        else:
            raise ValueError(action)


def run(previous, candidate):
    repo = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        for label, ref in (("old", previous), ("new", candidate)):
            revision = subprocess.check_output(
                ["git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"],
                text=True, cwd=repo).strip()
            print(label, revision, flush=True)
            target = directory / label
            target.mkdir()
            archive = directory / "src.tar"
            subprocess.run(["git", "archive", "--output", str(archive), revision, "kiwix_delta"],
                           check=True, cwd=repo)
            subprocess.run(["tar", "-xf", archive, "-C", target], check=True)

        for label, action in (("old", "seed"), ("new", "read"), ("new", "update"), ("old", "rollback")):
            subprocess.run([sys.executable, "-I", str(Path(__file__).resolve()), "--fixture",
                            directory / label, directory / "test.db", action], cwd=directory, check=True)
    print("Read-only digest unchanged. Previous reader accepted current updates and inserts.")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    if len(sys.argv) == 5 and sys.argv[1] == "--fixture":
        check(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4])
    elif len(sys.argv) == 3:
        run(*sys.argv[1:])
    else:
        raise SystemExit("usage: check_compatibility.py PREVIOUS_COMMIT CANDIDATE_COMMIT")
