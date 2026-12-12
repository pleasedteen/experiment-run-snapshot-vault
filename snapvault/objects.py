"""Content-addressed object store and per-version file manifests."""
from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from typing import Iterable, Iterator

from .util import (
    CHUNK,
    CorruptObject,
    VaultError,
    canonical_json,
    fsync_dir,
    new_id,
    pretty_json,
    rmtree_quiet,
    test_pause,
    unlink_quiet,
    write_atomic,
)

MANIFEST_NAME = "manifest.json"
COMMIT_NAME = "commit.json"
REFS_OK_NAME = "refs.ok"
OBJECTS_DIR = "objects"


# --------------------------------------------------------------------------
# blob store
# --------------------------------------------------------------------------
class BlobStore:
    """Global, cross-version content-addressed store: blobs/<aa>/<sha256>."""

    def __init__(self, root: str):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def path(self, sha: str) -> str:
        return os.path.join(self.root, sha[:2], sha)

    def exists(self, sha: str) -> bool:
        return os.path.isfile(self.path(sha))

    def publish_file(self, staged: str, sha: str) -> bool:
        """Hard-link a fully hashed staging file into the store.

        Returns True if this call created the blob.  Callers must keep the
        staging copy around until their version is committed: a concurrent
        collector may unlink a published-but-unreferenced blob at any time.
        """
        dest = self.path(sha)
        parent = os.path.dirname(dest)
        for _ in range(50):
            if os.path.exists(dest):
                return False
            try:
                os.makedirs(parent, exist_ok=True)
                os.link(staged, dest)
            except FileExistsError:
                return False
            except FileNotFoundError:
                # the collector may have pruned an empty fan-out directory
                continue
            except OSError as exc:
                # cross-device or unsupported hard links: fall back to a copy
                import errno

                if exc.errno not in (errno.EXDEV, errno.EPERM, errno.ENOTSUP):
                    raise
                tmp = dest + ".tmp." + new_id()
                with open(staged, "rb") as s, open(tmp, "wb") as d:
                    while True:
                        chunk = s.read(CHUNK)
                        if not chunk:
                            break
                        d.write(chunk)
                    d.flush()
                    os.fsync(d.fileno())
                try:
                    os.link(tmp, dest)
                except FileExistsError:
                    pass
                finally:
                    unlink_quiet(tmp)
                return True
            fsync_dir(parent)
            return True
        raise VaultError(f"could not publish blob {sha}")

    def iter_entries(self) -> Iterator[tuple[str, str, int]]:
        """Yield (sha, path, size) for every blob on disk."""
        try:
            names = os.listdir(self.root)
        except FileNotFoundError:
            return
        for fan in names:
            fan_dir = os.path.join(self.root, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            try:
                inner = os.listdir(fan_dir)
            except FileNotFoundError:
                continue
            for name in inner:
                path = os.path.join(fan_dir, name)
                try:
                    st = os.lstat(path)
                except FileNotFoundError:
                    continue
                if os.path.isfile(path):
                    yield name, path, st.st_size

    def prune_empty_dirs(self) -> int:
        removed = 0
        try:
            names = os.listdir(self.root)
        except FileNotFoundError:
            return 0
        for fan in names:
            fan_dir = os.path.join(self.root, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            try:
                if not os.listdir(fan_dir):
                    os.rmdir(fan_dir)
                    removed += 1
            except OSError:
                pass
        return removed


# --------------------------------------------------------------------------
# backup staging
# --------------------------------------------------------------------------
class Staging:
    """Private workspace for a single, still-uncommitted backup.

    It lives under <repo>/tmp so the collector can see (and eventually sweep)
    leftovers from crashed runs, but never touches the staging directory of a
    live process.
    """

    def __init__(self, tmp_root: str, vid: str, started: int | None = None):
        self.dir = os.path.join(tmp_root, f"backup-{vid}.{new_id()[:8]}")
        os.makedirs(self.dir)
        write_atomic(
            os.path.join(self.dir, "owner.json"),
            canonical_json(
                {
                    "pid": os.getpid(),
                    "started": started,
                    "created": time.time(),
                    "kind": "backup",
                }
            ),
        )
        fsync_dir(tmp_root)

    def incoming_path(self) -> str:
        return os.path.join(self.dir, "incoming-" + new_id())

    def staged_path(self, sha: str) -> str:
        return os.path.join(self.dir, "s-" + sha)

    def pin(self, sha: str) -> None:
        """Mark *sha* as belonging to this in-progress backup.

        Written before the blob is published, so a concurrent gc can tell
        "content of a live backup" apart from "garbage".
        """
        pin_dir = os.path.join(self.dir, "pin")
        os.makedirs(pin_dir, exist_ok=True)
        marker = os.path.join(pin_dir, sha)
        if not os.path.exists(marker):
            fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            os.close(fd)

    def adopt(self, incoming: str, sha: str) -> str:
        dest = self.staged_path(sha)
        if os.path.exists(dest):
            unlink_quiet(incoming)
        else:
            os.replace(incoming, dest)
        return dest

    def cleanup(self) -> None:
        rmtree_quiet(self.dir)


def hash_into(path: str, dest: str) -> tuple[str, int, int]:
    """Stream *path* into *dest*; return (sha256, size, mode)."""
    st = os.stat(path)
    mode = st.st_mode & 0o7777
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as src, open(dest, "wb") as out:
        while True:
            chunk = src.read(CHUNK)
            if not chunk:
                break
            h.update(chunk)
            out.write(chunk)
            size += len(chunk)
        out.flush()
        os.fsync(out.fileno())
    return h.hexdigest(), size, mode


# --------------------------------------------------------------------------
# manifests / refs
# --------------------------------------------------------------------------
@dataclass
class Entry:
    path: str
    sha256: str
    size: int
    mode: int

    def to_json(self) -> dict:
        return {"path": self.path, "sha256": self.sha256, "size": self.size, "mode": self.mode}


def build_manifest(
    vid: str,
    source: str,
    message: str,
    entries: Iterable[Entry],
    created_at: str,
) -> tuple[dict, bytes]:
    files = [e.to_json() for e in sorted(entries, key=lambda e: os.fsencode(e.path))]
    total = sum(f["size"] for f in files)
    blob_count = len({e["sha256"] for e in files})
    manifest = {
        "format": 1,
        "version": vid,
        "created_at": created_at,
        "source": source,
        "message": message,
        "file_count": len(files),
        "total_bytes": total,
        "blob_count": blob_count,
        "files": files,
    }
    return manifest, pretty_json(manifest)


def write_version_dir(
    versions_root: str,
    manifest: dict,
    manifest_bytes: bytes,
    ref_entries: Iterable[Entry] | None = None,
    write_refs: bool = True,
) -> str:
    """Materialize a version directory; commit.json is deliberately last.

    The caller must hold the repository lock.  A directory without a valid
    commit.json is never considered a version and can be swept by gc.

    Full manifests normally get the per-blob ``objects/**/*.ref`` secondary
    index.  Compact delta manifests are authoritative themselves and do not
    get a partial ref index (a partial fallback could otherwise look complete
    to GC).
    """
    vid = manifest["version"]
    vdir = os.path.join(versions_root, vid)
    os.makedirs(vdir, exist_ok=True)
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    write_atomic(os.path.join(vdir, MANIFEST_NAME), manifest_bytes)

    objects_dir = os.path.join(vdir, OBJECTS_DIR)
    os.makedirs(objects_dir, exist_ok=True)
    if write_refs:
        if ref_entries is not None:
            ref_source = list(ref_entries)
        else:
            ref_source = [
                Entry(
                    path=f["path"],
                    sha256=f["sha256"],
                    size=int(f["size"]),
                    mode=int(f.get("mode", 0o644)),
                )
                for f in manifest.get("files", [])
            ]
        grouped: dict[str, dict] = {}
        for entry in ref_source:
            ref = grouped.setdefault(entry.sha256, {"size": entry.size, "paths": []})
            ref["paths"].append(entry.path)
        for sha, ref in grouped.items():
            ref_doc = {"sha256": sha, "size": ref["size"], "paths": sorted(ref["paths"], key=os.fsencode)}
            write_atomic(
                os.path.join(objects_dir, sha[:2], sha + ".ref"),
                canonical_json(ref_doc),
            )
            fsync_dir(os.path.join(objects_dir, sha[:2]))
        fsync_dir(objects_dir)
    write_atomic(os.path.join(vdir, REFS_OK_NAME), (manifest_sha + "\n").encode("ascii"))
    test_pause("after-manifest", 0)

    commit = {
        "format": 1,
        "id": vid,
        "committed_at": time.time_ns(),
        "committed_at_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "created_at": manifest["created_at"],
        "source": manifest["source"],
        "message": manifest["message"],
        "manifest_sha256": manifest_sha,
        "file_count": manifest["file_count"],
        "total_bytes": manifest["total_bytes"],
        "blob_count": manifest["blob_count"],
    }
    if manifest.get("kind") == "snapvault-delta-manifest":
        commit["metadata_kind"] = "delta"
        commit["parent_version"] = manifest.get("parent_version")
        commit["change_count"] = manifest.get("change_count", 0)
    write_atomic(os.path.join(vdir, COMMIT_NAME), pretty_json(commit))
    test_pause("after-commit", 0)
    fsync_dir(versions_root)
    return vdir


def read_json_file(path: str) -> dict:
    with open(path, "rb") as fh:
        return json.loads(fh.read())


def load_manifest(
    vdir: str,
    manifest_sha: str,
    _seen: set[str] | None = None,
) -> list[Entry]:
    path = os.path.join(vdir, MANIFEST_NAME)
    try:
        with open(path, "rb") as fh:
            raw = fh.read()
    except FileNotFoundError:
        raise CorruptObject(manifest_sha, f"missing manifest in {os.path.basename(vdir)}")
    actual = hashlib.sha256(raw).hexdigest()
    if actual != manifest_sha:
        raise CorruptObject(manifest_sha, f"manifest digest mismatch in {os.path.basename(vdir)}")
    doc = json.loads(raw)
    from .delta import is_delta_doc, resolve_delta

    if is_delta_doc(doc):
        return resolve_delta(vdir, doc, _seen)

    entries = []
    for f in doc.get("files", []):
        entries.append(Entry(f["path"], f["sha256"], int(f["size"]), int(f.get("mode", 0o644))))
    return entries


def regenerate_refs(vdir: str, manifest_sha: str) -> int:
    """Rebuild objects/**/*.ref from the manifest.  Returns refs written."""
    entries = load_manifest(vdir, manifest_sha)
    objects_dir = os.path.join(vdir, OBJECTS_DIR)
    rmtree_quiet(objects_dir)
    os.makedirs(objects_dir, exist_ok=True)
    grouped: dict[str, dict] = {}
    for e in entries:
        ref = grouped.setdefault(e.sha256, {"size": e.size, "paths": []})
        ref["paths"].append(e.path)
    for sha, ref in grouped.items():
        write_atomic(
            os.path.join(objects_dir, sha[:2], sha + ".ref"),
            canonical_json(
                {"sha256": sha, "size": ref["size"], "paths": sorted(ref["paths"], key=os.fsencode)}
            ),
        )
        fsync_dir(os.path.join(objects_dir, sha[:2]))
    write_atomic(os.path.join(vdir, REFS_OK_NAME), (manifest_sha + "\n").encode("ascii"))
    return len(grouped)
