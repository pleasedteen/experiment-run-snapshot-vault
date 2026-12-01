"""Shared helpers for the snapvault test-suite (stdlib unittest only)."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT_ROOT = REPO_ROOT
FIXTURES = os.path.join(REPO_ROOT, "tests", "fixtures", "sample_data")

sys.path.insert(0, PROJECT_ROOT)
from snapvault.store import Repository  # noqa: E402


def python_cli() -> list[str]:
    # -I keeps the interpreter from picking up stray modules from the cwd;
    # bin/snapvault inserts the project root explicitly.
    return [sys.executable, "-I", os.path.join(PROJECT_ROOT, "bin", "snapvault")]


def run_cli(args, cwd=None, env=None, timeout=60, input_bytes=None):
    """Run the snapvault CLI in a subprocess and return CompletedProcess."""
    full_env = dict(os.environ)
    full_env["PYTHONPATH"] = PROJECT_ROOT
    if env:
        full_env.update(env)
    return subprocess.run(
        python_cli() + list(args),
        cwd=cwd or PROJECT_ROOT,
        env=full_env,
        capture_output=True,
        input=input_bytes,
        timeout=timeout,
    )


def cli_ok(args, **kw):
    cp = run_cli(args, **kw)
    if cp.returncode != 0:
        raise AssertionError(
            f"command failed ({cp.returncode}): {args}\n"
            f"stdout:\n{cp.stdout.decode(errors='replace')}\n"
            f"stderr:\n{cp.stderr.decode(errors='replace')}"
        )
    return cp


def copy_fixture(dest_root: str) -> str:
    """Copy the sample fixture into a fresh directory; returns its path."""
    dest = os.path.join(dest_root, "source")
    shutil.copytree(FIXTURES, dest)
    return dest


def tree_bytes(root: str) -> dict[str, bytes]:
    """Map relative path -> bytes for all regular files under *root*."""
    out = {}
    for base, _dirs, files in os.walk(root):
        for name in files:
            full = os.path.join(base, name)
            if not os.path.isfile(full) or os.path.islink(full):
                continue
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            with open(full, "rb") as fh:
                out[rel] = fh.read()
    return out


def wait_for_file(path: str, timeout: float = 30.0, interval: float = 0.01) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(interval)
    return False


def wait_for_condition(fn, timeout: float = 30.0, interval: float = 0.01) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if fn():
            return True
        time.sleep(interval)
    return False


def object_store_files(repo: str) -> list[str]:
    """Physical content carriers: loose blobs and pack carriers."""
    out = []
    for sub in ("objects", "packs"):
        root = os.path.join(repo, sub)
        for base, _dirs, files in os.walk(root):
            for name in files:
                out.append(os.path.join(base, name))
    return sorted(out)


def pack_files(repo: str) -> list[str]:
    root = os.path.join(repo, "packs")
    out = []
    for base, _dirs, files in os.walk(root):
        for name in files:
            if name.endswith(".pack"):
                out.append(os.path.join(base, name))
    return sorted(out)


def loose_blob_files(repo: str) -> list[str]:
    root = os.path.join(repo, "objects")
    out = []
    for base, _dirs, files in os.walk(root):
        for name in files:
            out.append(os.path.join(base, name))
    return sorted(out)


def read_file(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def blob_contents(repo: str) -> list[bytes]:
    """Logical blob contents across loose objects and pack records."""
    import hashlib
    import struct

    out = []
    for path in loose_blob_files(repo):
        out.append(read_file(path))
    for path in pack_files(repo):
        data = read_file(path)
        pos = 4  # magic
        while pos < len(data):
            (length,) = struct.unpack(">Q", data[pos:pos + 8])
            start = pos + 8 + 32
            out.append(data[start:start + length])
            pos = start + length
    return out


def repo_entries(repo: str) -> int:
    """Count of files plus directories anywhere under the repository."""
    total = 0
    for _base, dirs, files in os.walk(repo):
        total += len(dirs) + len(files)
    return total


def find_pack_for_blob(repo: str, sha: str) -> tuple[str, dict] | None:
    """Return (pack_path, entry) for a packed blob, or None if loose/missing."""
    import json

    packs_root = os.path.join(repo, "packs")
    for base, _dirs, files in os.walk(packs_root):
        for name in files:
            if not name.endswith(".idx"):
                continue
            with open(os.path.join(base, name), "rb") as fh:
                doc = json.loads(fh.read())
            for entry in doc.get("entries", []):
                if entry["sha256"] == sha:
                    return os.path.join(base, name[:-4]), entry
    return None


def corrupt_logical_blob(repo: str, content: bytes) -> str:
    """Corrupt the stored bytes of the blob whose plaintext is *content*.

    Works for both loose objects and pack records.  Returns the damaged path.
    """
    import hashlib
    import struct

    from snapvault.packs import HEADER_SIZE

    sha = hashlib.sha256(content).hexdigest()
    loose = os.path.join(repo, "objects", sha[:2], sha)
    if os.path.isfile(loose):
        os.chmod(loose, 0o644)
        with open(loose, "wb") as out:
            out.write(b"XXXX" + content[4:])
        return loose
    found = find_pack_for_blob(repo, sha)
    if found is None:
        raise AssertionError(f"blob {sha} not found in {repo}")
    pack_path, entry = found
    os.chmod(pack_path, 0o644)
    # Flip a byte inside the record's data region (never touch the header).
    data_pos = entry["offset"] + HEADER_SIZE
    with open(pack_path, "r+b") as out:
        out.seek(data_pos)
        first = out.read(1)
        out.seek(data_pos)
        out.write(bytes([first[0] ^ 0xFF]))
    return pack_path


def build_legacy_version(repo: Repository, source: str, message: str = "legacy"):
    """Commit a version using the pre-pack layout (one .ref file per blob).

    Used to prove new code keeps reading, restoring and collecting repositories
    written by the previous on-disk format.
    """
    from snapvault.backup import _walk_source
    from snapvault.objects import (
        Entry,
        Staging,
        build_manifest,
        hash_into,
        write_legacy_version_dir,
    )
    from snapvault.store import current_proc_start
    from snapvault.util import new_id, now_iso

    vid = new_id()
    staging = Staging(repo.tmp_root, vid, current_proc_start())
    entries = []
    try:
        for rel, full in _walk_source(source):
            incoming = staging.incoming_path()
            sha, size, mode = hash_into(full, incoming)
            if not repo.blobs.exists(sha):
                repo.blobs.publish_file(staging.adopt(incoming, sha), sha)
            else:
                os.unlink(incoming)
            entries.append(Entry(rel, sha, size, mode))
        manifest, mbytes = build_manifest(
            vid, os.path.abspath(source), message, entries, now_iso()
        )
        with repo.lock():
            vdir = write_legacy_version_dir(repo.versions_root, manifest, mbytes)
        repo._write_index_from_disk()
    finally:
        staging.cleanup()
    return vid


def dir_size(root: str) -> int:
    total = 0
    for base, _dirs, files in os.walk(root):
        for name in files:
            try:
                total += os.lstat(os.path.join(base, name)).st_size
            except OSError:
                pass
    return total
