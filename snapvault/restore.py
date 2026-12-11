"""Verified restore of whole versions or single files."""
from __future__ import annotations

import hashlib
import os
import tempfile

from .objects import block_length, load_manifest
from .store import Repository, VersionMeta
from .util import (
    CHUNK,
    CorruptObject,
    NotFoundError,
    VaultError,
    fsync_dir,
)

DEFAULT_BLOCK_SIZE = 4096

# Errors that mean the on-disk blob is unusable (not just "object was pruned").
def _is_corruption(exc: BaseException) -> bool:
    return isinstance(exc, CorruptObject)


class FileProblem:
    def __init__(self, path: str, sha: str, kind: str, detail: str):
        self.path = path
        self.sha = sha
        self.kind = kind  # "missing" | "corrupt"
        self.detail = detail

    def __str__(self) -> str:
        return f"{self.path}: {self.kind} object {self.sha} ({self.detail})"


def _copy_verified(blob_path: str, expected_sha: str, out_fh, expected_size: int | None) -> int:
    """Stream blob -> out_fh, hashing as we go; raise CorruptObject on mismatch."""
    h = hashlib.sha256()
    total = 0
    try:
        with open(blob_path, "rb") as src:
            while True:
                chunk = src.read(CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                out_fh.write(chunk)
                total += len(chunk)
    except FileNotFoundError:
        raise CorruptObject(expected_sha, "missing object")
    actual = h.hexdigest()
    if actual != expected_sha:
        raise CorruptObject(expected_sha, f"digest mismatch (got {actual})")
    if expected_size is not None and total != expected_size:
        raise CorruptObject(expected_sha, f"size mismatch ({total} != {expected_size})")
    return total


def verify_blob(repo: Repository, sha: str, size: int | None = None) -> None:
    path = repo.blobs.path(sha)
    if not os.path.isfile(path):
        raise CorruptObject(sha, "missing object")
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(CHUNK)
            if not chunk:
                break
            h.update(chunk)
    if h.hexdigest() != sha:
        raise CorruptObject(sha, "digest mismatch")
    if size is not None and os.path.getsize(path) != size:
        raise CorruptObject(sha, "size mismatch")


def entry_content_specs(entry) -> list[tuple[str, int]]:
    """Return ``(content_sha, expected_size)`` for every object in an entry."""
    if entry.blocks:
        block_size = entry.block_size or DEFAULT_BLOCK_SIZE
        return [
            (
                sha,
                block_length(entry.size, block_size, i, len(entry.blocks)),
            )
            for i, sha in enumerate(entry.blocks)
        ]
    return [(entry.sha256, entry.size)]


def copy_entry_verified(repo: Repository, entry, out_fh) -> int:
    """Copy an ordinary entry or a block-backed image, verifying every object."""
    total = 0
    for sha, expected_size in entry_content_specs(entry):
        total += _copy_verified(repo.blobs.path(sha), sha, out_fh, expected_size)
    if entry.blocks and total != entry.size:
        raise CorruptObject(entry.sha256, f"block assembly size mismatch ({total} != {entry.size})")
    return total


def restore_version(
    repo: Repository,
    version: VersionMeta,
    destination: str,
    only: str | None = None,
    overwrite: bool = True,
) -> tuple[int, list[FileProblem]]:
    """Restore *version* into *destination*.

    With *only* set, restore just that relative path.  All required blobs are
    verified; if any is corrupt/missing nothing is written (the destination is
    left exactly as it was).  Returns (files_written, problems).

    A shared repository lock is held while blobs are read, so a concurrent gc
    cannot unlink an object mid-restore.
    """
    with repo.lock(shared=True):
        return _restore_version_locked(repo, version, destination, only, overwrite)


def _restore_version_locked(
    repo: Repository,
    version: VersionMeta,
    destination: str,
    only: str | None,
    overwrite: bool,
) -> tuple[int, list[FileProblem]]:
    entries = load_manifest(version.dir, version.manifest_sha)
    if only is not None:
        wanted = only.replace(os.sep, "/").lstrip("/")
        selected = [e for e in entries if e.path == wanted]
        if not selected:
            # allow restoring a directory prefix
            prefix = wanted.rstrip("/") + "/"
            selected = [e for e in entries if e.path.startswith(prefix)]
        if not selected:
            raise NotFoundError(f"version {version.id} has no file {only!r}")
        entries = selected

    problems: list[FileProblem] = []
    sha_entries: dict[str, list] = {}
    sha_sizes: dict[str, int] = {}
    for e in entries:
        for sha, size in entry_content_specs(e):
            sha_entries.setdefault(sha, []).append(e)
            sha_sizes.setdefault(sha, size)

    checked: set[str] = set()
    for sha, size in sha_sizes.items():
        if sha in checked:
            continue
        checked.add(sha)
        try:
            verify_blob(repo, sha, size)
        except CorruptObject as exc:
            for f in sha_entries[sha]:
                problems.append(FileProblem(f.path, sha, "corrupt", str(exc)))
        except FileNotFoundError:
            for f in sha_entries[sha]:
                problems.append(FileProblem(f.path, sha, "missing", "missing object"))
    if problems:
        return 0, problems

    dest_abs = os.path.abspath(destination)
    written = 0
    # Write everything to temp files first, then rename into place, so a failed
    # run never leaves a half-restored tree.
    pending: list[tuple[str, str]] = []
    try:
        for e in entries:
            target = _safe_join(dest_abs, e.path)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            fd, tmp = tempfile.mkstemp(prefix=".snapvault-restore.", dir=os.path.dirname(target))
            try:
                with os.fdopen(fd, "wb") as out:
                    copy_entry_verified(repo, e, out)
                    out.flush()
                    os.fsync(out.fileno())
                os.chmod(tmp, e.mode or 0o644)
            except BaseException:
                os.unlink(tmp)
                raise
            pending.append((tmp, target))
        if not overwrite:
            for _tmp, target in pending:
                if os.path.exists(target):
                    raise VaultError(f"refusing to overwrite {target}")
        for tmp, target in pending:
            os.replace(tmp, target)
            written += 1
        for d in sorted({os.path.dirname(t) for _tmp, t in pending}):
            fsync_dir(d)
    except BaseException:
        for tmp, _target in pending:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        raise
    return written, []


def _safe_join(root: str, relpath: str) -> str:
    """Join a manifest-relative path to *root*, refusing escapes."""
    if "\x00" in relpath:
        raise VaultError("refusing path containing NUL from manifest")
    parts = relpath.split("/")
    if not parts or any(p in ("", ".", "..") for p in parts):
        raise VaultError(f"refusing unsafe path from manifest: {relpath!r}")
    return os.path.join(root, *parts)


def restore_file_to(
    repo: Repository,
    version: VersionMeta,
    relpath: str,
    destination_file: str,
) -> int:
    """Restore a single version file to an explicit *destination_file*.

    Only that file's blob is read.  On corruption nothing is written.
    """
    with repo.lock(shared=True):
        return _restore_file_to_locked(repo, version, relpath, destination_file)


def _restore_file_to_locked(
    repo: Repository,
    version: VersionMeta,
    relpath: str,
    destination_file: str,
) -> int:
    entries = load_manifest(version.dir, version.manifest_sha)
    wanted = relpath.replace(os.sep, "/").lstrip("/")
    matches = [e for e in entries if e.path == wanted]
    if not matches:
        raise NotFoundError(f"version {version.id} has no file {relpath!r}")
    entry = matches[0]
    dest_abs = os.path.abspath(destination_file)
    os.makedirs(os.path.dirname(dest_abs) or ".", exist_ok=True)
    fd, tmp = tempfile.mkstemp(
        prefix=".snapvault-restore.", dir=os.path.dirname(dest_abs) or "."
    )
    try:
        with os.fdopen(fd, "wb") as out:
            written = copy_entry_verified(repo, entry, out)
            out.flush()
            os.fsync(out.fileno())
        os.chmod(tmp, entry.mode or 0o644)
        os.replace(tmp, dest_abs)
        fsync_dir(os.path.dirname(dest_abs) or ".")
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return written
