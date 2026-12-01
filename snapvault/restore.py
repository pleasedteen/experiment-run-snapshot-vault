"""Verified restore of whole versions or single files."""
from __future__ import annotations

import hashlib
import os
import tempfile

from .objects import load_manifest
from .store import Repository, VersionMeta
from .util import (
    CHUNK,
    CorruptObject,
    NotFoundError,
    VaultError,
    fsync_dir,
)


class FileProblem:
    def __init__(self, path: str, sha: str, kind: str, detail: str):
        self.path = path
        self.sha = sha
        self.kind = kind  # "missing" | "corrupt"
        self.detail = detail

    def __str__(self) -> str:
        return f"{self.path}: {self.kind} object {self.sha} ({self.detail})"


def _copy_verified(repo: Repository, sha: str, expected_size: int, out_fh) -> int:
    """Stream one blob into out_fh, hashing as we go.

    For packed content only the selected record is read and checked, so
    corruption of another record in the same carrier cannot fail this call.
    """
    h = hashlib.sha256()
    total = 0
    loose = repo.blobs.path(sha)
    if os.path.isfile(loose):
        try:
            with open(loose, "rb") as src:
                while True:
                    chunk = src.read(CHUNK)
                    if not chunk:
                        break
                    h.update(chunk)
                    out_fh.write(chunk)
                    total += len(chunk)
        except FileNotFoundError:
            raise CorruptObject(sha, "missing object")
    else:
        found = repo.packs.find(sha)
        if found is None:
            raise CorruptObject(sha, "missing object")
        pack_id, entry = found
        fh = repo.packs.open_span(pack_id, entry)
        try:
            remaining = entry["size"]
            while remaining > 0:
                chunk = fh.read(min(CHUNK, remaining))
                if not chunk:
                    raise CorruptObject(sha, "truncated pack record")
                h.update(chunk)
                out_fh.write(chunk)
                total += len(chunk)
                remaining -= len(chunk)
        finally:
            fh.close()
    actual = h.hexdigest()
    if actual != sha:
        raise CorruptObject(sha, f"digest mismatch (got {actual})")
    if total != expected_size:
        raise CorruptObject(sha, f"size mismatch ({total} != {expected_size})")
    return total


def verify_blob(repo: Repository, sha: str, size: int | None = None) -> None:
    """Verify one blob wherever it is stored, reading only its own bytes."""
    loose = repo.blobs.path(sha)
    if os.path.isfile(loose):
        h = hashlib.sha256()
        with open(loose, "rb") as fh:
            while True:
                chunk = fh.read(CHUNK)
                if not chunk:
                    break
                h.update(chunk)
        if h.hexdigest() != sha:
            raise CorruptObject(sha, "digest mismatch")
        if size is not None and os.path.getsize(loose) != size:
            raise CorruptObject(sha, "size mismatch")
        return
    found = repo.packs.find(sha)
    if found is None:
        raise CorruptObject(sha, "missing object")
    pack_id, entry = found
    if size is not None and entry["size"] != size:
        raise CorruptObject(sha, f"size mismatch ({entry['size']} != {size})")
    repo.packs.span_verify(pack_id, entry)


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
    checked: set[str] = set()
    for e in entries:
        if e.sha256 in checked:
            continue
        checked.add(e.sha256)
        try:
            verify_blob(repo, e.sha256, e.size)
        except CorruptObject as exc:
            for f in entries:
                if f.sha256 == e.sha256:
                    problems.append(FileProblem(f.path, f.sha256, "corrupt", str(exc)))
        except FileNotFoundError:
            for f in entries:
                if f.sha256 == e.sha256:
                    problems.append(FileProblem(f.path, f.sha256, "missing", "missing object"))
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
                    _copy_verified(repo, e.sha256, e.size, out)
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

    Only that file's blob is read.  On corruption nothing is written and the
    caller can use Repository.locate_blob() to enumerate every (version, path)
    that shares the damaged content.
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
            _copy_verified(repo, entry.sha256, entry.size, out)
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
    return entry.size
