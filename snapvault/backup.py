"""Snapshot creation (backup).

Metadata and blob publications are written under a short exclusive lock; the
expensive part (hashing/copying bytes) happens outside it, so a paused backup
never blocks a concurrent gc.

Commit protocol:
  1. stream each source file into <repo>/tmp/backup-<id>.*/ , fsync it, hash it
     and hard-link the staged copy into objects/ (global, content addressed)
  2. write versions/<id>/manifest.json
  3. write versions/<id>/objects/**/*.ref and refs.ok   (rebuildable index)
  4. write versions/<id>/commit.json                     (the commit point)
  5. merge the version entry into index.json
Anything before 4 is invisible; step 5 is optional because index.json is
derived from the per-version metadata.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

from .delta import build_delta_document, diff_entries, encode_delta
from .objects import (
    COMMIT_NAME,
    Entry,
    Staging,
    build_manifest,
    hash_into,
    load_manifest,
    read_json_file,
    write_version_dir,
)
from .store import Repository, VersionMeta, current_proc_start
from .util import (
    CorruptObject,
    VaultError,
    is_regular_file,
    new_id,
    now_iso,
    test_pause,
    warn,
)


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
    blobs = repo.blobs
    staged: dict[str, str] = {}  # sha -> staged copy kept alive until commit
    entry_objs: list[Entry] = []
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
                dedup_bytes += size
                os.unlink(incoming)
            else:
                staging.pin(sha)
                staged[sha] = staging.adopt(incoming, sha)
                if blobs.exists(sha):
                    dedup_bytes += size
                blobs.publish_file(staged[sha], sha)
            entry_objs.append(Entry(rel, sha, size, mode))
            seen += 1
            if hook is not None:
                hook(seen, rel)
            test_pause("after-file", seen)

        created_at = now_iso()
        full_manifest, full_bytes = build_manifest(
            vid, source_abs, message, entry_objs, created_at
        )
        with repo.lock():
            # A gc that ran while this backup was paused may have removed
            # published-but-unreferenced blobs.  Re-publish every blob from the
            # private staging copies, under the lock, *before* committing, so a
            # committed version never references a missing object.
            for sha, staged_path in staged.items():
                if not blobs.exists(sha):
                    blobs.publish_file(staged_path, sha)
            for sha in staged:
                if not blobs.exists(sha):
                    raise VaultError(
                        f"object {sha} vanished during commit; aborting backup"
                    )
            test_pause("before-commit", 0)

            manifest: dict = full_manifest
            mbytes: bytes = full_bytes
            write_refs = True
            parent = repo.current()
            if parent is not None:
                try:
                    parent_entries = load_manifest(parent.dir, parent.manifest_sha)
                    upserts, deletes = diff_entries(parent_entries, entry_objs)
                    delta_manifest = build_delta_document(
                        version=vid,
                        source=source_abs,
                        message=message,
                        created_at=created_at,
                        current_entries=entry_objs,
                        parent_version=parent.id,
                        parent_manifest_sha=parent.manifest_sha,
                        upserts=upserts,
                        deletes=deletes,
                    )
                    delta_bytes = encode_delta(delta_manifest)
                    changed_count = len(upserts) + len(deletes)
                    # Use a delta only for an incremental update of the same
                    # lineage.  A nearly new/entirely different tree is stored
                    # as one self-contained full manifest even if compact JSON
                    # would make its operation list slightly shorter.
                    incremental = changed_count == 0 or (
                        len(upserts) < len(entry_objs)
                        and len(deletes) < len(parent_entries)
                    )
                    if incremental and len(delta_bytes) < len(full_bytes):
                        manifest = delta_manifest
                        mbytes = delta_bytes
                        write_refs = False
                except (CorruptObject, OSError, ValueError, KeyError, TypeError) as exc:
                    warn(
                        "could not build metadata delta against "
                        f"{parent.id if parent is not None else 'parent'}; "
                        f"storing a full manifest: {exc}"
                    )

            vdir = write_version_dir(
                repo.versions_root,
                manifest,
                mbytes,
                write_refs=write_refs,
            )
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
