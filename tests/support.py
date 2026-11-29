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
    return [read_file(p) for p in object_store_files(repo)]


def dir_size(root: str) -> int:
    total = 0
    for base, _dirs, files in os.walk(root):
        for name in files:
            try:
                total += os.lstat(os.path.join(base, name)).st_size
            except OSError:
                pass
    return total
