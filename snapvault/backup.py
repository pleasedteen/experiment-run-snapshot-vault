"""Snapshot creation (backup).

Expensive work (reading and hashing source files) happens in a private
staging directory outside the repository lock, so a paused backup never blocks
a concurrent gc.  Nothing global is published during that phase: every blob
stays in the private staging area and is pinned by name.  Publication happens
in one short locked section at commit time, where small blobs are grouped into
pack carriers and large blobs stay as loose objects.

Commit protocol (all under the exclusive lock):
  1. publish staged content: small blobs -> packs/<id>.pack(+.idx),
     large blobs -> objects/<aa>/<sha>; content already in the store is shared
  2. write versions/<id>/manifest.json
  3. write versions/<id>/refs.json          (single-file secondary index)
  4. write versions/<id>/commit.json        (the commit point)
  5. merge the version entry into index.json
Anything before 4 is invisible; step 5 is optional because index.json is
derived from the per-version metadata.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

from .objects import (
    COMMIT_NAME,
    Entry,
    Staging,
    build_manifest,
    hash_into,
    read_json_file,
    write_version_dir,
)
from .packs import plan_packing
from .store import Repository, VersionMeta, current_proc_start
from .util import VaultError, is_regular_file, new_id, now_iso, test_pause, warn


@dataclass
class BackupResult:
    version: VersionMeta
    file_count: int
    total_bytes: int
    blob_count: int
    deduplicated_bytes: int


def _walk_source(source: str):
    """Yield (relpath, abspath) for every regular file, never following links."""
    root = os.path.abspath(source)
    if not os.path.isdir(root):
        raise VaultError(f"source is not a directory: {source}")
    for base, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = sorted(d for d in dirs if not os.path.islink(os.path.join(base, d)))
        for name in sorted(files):
            full = os.path.join(base, name)
            if not is_regular_file(full):
                continue
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            yield rel, full


def create_version(
    repo: Repository,
    source: str,
    message: str = "",
    hook=None,
) -> BackupResult:
    """Archive every regular file under *source* as a new version.

    *hook* is called as hook(count, relpath) after each file has been staged;
    it exists so tests can pause a backup at a precise point.
    """
    source_abs = os.path.abspath(source)
    if not os.path.isdir(source_abs):
        raise VaultError(f"source is not a directory: {source}")

    vid = new_id()
    staging = Staging(repo.tmp_root, vid, current_proc_start())
    staged: dict[str, str] = {}  # sha -> private staged copy kept until commit
    entry_objs = []
    dedup_bytes = 0
    seen = 0

    try:
        for rel, full in _walk_source(source_abs):
            incoming = staging.incoming_path()
            try:
                sha, size, mode = hash_into(full, incoming)
            except FileNotFoundError:
                continue
            except PermissionError:
                warn(f"skipping unreadable file: {rel}")
                continue
            if sha in staged:
                # Same content appears twice within this source tree.
                dedup_bytes += size
                os.unlink(incoming)
            else:
                staging.pin(sha)
                staged[sha] = staging.adopt(incoming, sha)
                if repo.content_exists(sha):
                    # Already stored by an earlier version: shared, not copied.
                    dedup_bytes += size
            entry_objs.append(Entry(rel, sha, size, mode))
            seen += 1
            if hook is not None:
                hook(seen, rel)
            test_pause("after-file", seen)

        created_at = now_iso()
        manifest, mbytes = build_manifest(vid, source_abs, message, entry_objs, created_at)
        with repo.lock():
            _publish(repo, staging, staged)
            test_pause("before-commit", 0)
            vdir = write_version_dir(repo.versions_root, manifest, mbytes)
            commit = read_json_file(os.path.join(vdir, COMMIT_NAME))
            version = VersionMeta(id=vid, dir=vdir, commit=commit)
            refs: dict[str, set[str]] = {}
            for e in entry_objs:
                refs.setdefault(e.sha256, set()).add(e.path)
            repo.update_index_after_commit(version, refs)
    finally:
        staging.cleanup()

    return BackupResult(
        version=version,
        file_count=manifest["file_count"],
        total_bytes=manifest["total_bytes"],
        blob_count=manifest["blob_count"],
        deduplicated_bytes=dedup_bytes,
    )


def _publish(repo: Repository, staging: Staging, staged: dict[str, str]) -> None:
    """Publish all staged content under the caller's lock.

    Small blobs are grouped into pack carriers; large blobs remain loose.
    Content already present anywhere in the store (loose or packed) is shared
    and never written twice.  Staging copies are the source of truth, so even
    if a concurrent gc removed an unreferenced loose blob while this backup
    was paused, the committed version still gets every object it references.
    """
    to_publish = {sha: path for sha, path in staged.items() if not repo.content_exists(sha)}
    batches, loose_shas = plan_packing(to_publish)
    for batch in batches:
        repo.packs.write_pack(batch)
    for sha in loose_shas:
        repo.blobs.publish_file(staged[sha], sha)
    # Final safety check: a committed version must reference nothing missing.
    missing = [sha for sha in staged if not repo.content_exists(sha)]
    if missing:
        raise VaultError(
            f"object {missing[0]} vanished during commit; aborting backup"
        )
