"""Small shared helpers: hashing, fsync, canonical JSON, advisory locking."""
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import secrets
import signal
import stat
import sys
import time

CHUNK = 1024 * 1024


class VaultError(Exception):
    """Base class for all expected snapvault errors."""


class UsageError(VaultError):
    pass


class NotFoundError(VaultError):
    pass


class CorruptObject(VaultError):
    def __init__(self, blob_id: str, detail: str = ""):
        self.blob_id = blob_id
        super().__init__(f"corrupt object {blob_id}" + (f": {detail}" if detail else ""))


def canonical_json(obj) -> bytes:
    # ensure_ascii keeps on-disk metadata valid even for surrogate-escaped
    # (non-UTF-8) file names.
    return json.dumps(
        obj, ensure_ascii=True, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def pretty_json(obj) -> bytes:
    return (
        json.dumps(obj, ensure_ascii=True, sort_keys=True, indent=2) + "\n"
    ).encode("utf-8")


def new_id() -> str:
    return secrets.token_hex(16)


def hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fsync_file_atomic(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_atomic(path: str, data: bytes, mode: int = 0o644) -> None:
    """Write *data* to *path* atomically (temp file + fsync + rename)."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    tmp = os.path.join(directory, "." + os.path.basename(path) + ".tmp." + new_id())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    fsync_dir(directory)


def unlink_quiet(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def human_size(n: int) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024 or unit == "TiB":
            if unit == "B":
                return f"{n} {unit}"
            return f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n} B"


def is_regular_file(path: str) -> bool:
    try:
        st = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode)


def warn(msg: str) -> None:
    print(f"snapvault: warning: {msg}", file=sys.stderr)


def rmtree_quiet(path: str) -> None:
    """Best-effort recursive delete that never follows symlinks."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(st.st_mode):
        try:
            names = os.listdir(path)
        except FileNotFoundError:
            return
        for name in names:
            rmtree_quiet(os.path.join(path, name))
        try:
            os.rmdir(path)
        except FileNotFoundError:
            pass
    else:
        unlink_quiet(path)


class FileLock:
    """Advisory flock on a lock file.

    The lock file may be unlinked by a concurrent cleaner; on Linux the flock is
    held by the open file description, so unlinking does not release it.  After
    acquiring we therefore verify that the path still names our inode and retry
    if it does not.
    """

    def __init__(self, path: str, shared: bool = False):
        self.path = path
        self.shared = shared
        self.fd = None

    def __enter__(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        for _ in range(100):
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH if self.shared else fcntl.LOCK_EX)
            except BaseException:
                os.close(fd)
                raise
            try:
                st_fd = os.fstat(fd)
                st_path = os.stat(self.path)
            except FileNotFoundError:
                os.close(fd)
                continue
            if (st_fd.st_dev, st_fd.st_ino) == (st_path.st_dev, st_path.st_ino):
                self.fd = fd
                return self
            os.close(fd)
        raise VaultError(f"could not acquire lock {self.path}")

    def __exit__(self, *exc):
        if self.fd is not None:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_UN)
            finally:
                os.close(self.fd)
                self.fd = None
        return False


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def proc_info(pid: int) -> tuple[str, int] | None:
    """Return (state, starttime_jiffies) for *pid*, or None if it is gone."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            raw = fh.read()
        fields = raw.rsplit(b")", 1)[1].split()
        state = fields[0].decode("ascii", "replace")
        starttime = int(fields[19])
        return state, starttime
    except (OSError, IndexError, ValueError):
        return None


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.path.isdir("/proc"):
        info = proc_info(pid)
        return info is not None and info[0] not in ("Z", "X", "x")
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError as exc:
        if exc.errno == errno.ESRCH:
            return False
        return True
    return True


def test_pause(point: str, counter: int = 0, marker: str | None = None) -> None:
    """Test-only fault injection driven by environment variables.

    SNAPVAULT_TEST_PAUSE_AT=<point>[:<n>]  stop the process (SIGSTOP) at a
    named point; SNAPVAULT_TEST_MARKER=<file> is touched first so a test can
    wait for it.  Inert unless the variable is set.
    """
    spec = os.environ.get("SNAPVAULT_TEST_PAUSE_AT")
    if not spec:
        return
    want, _, count = spec.partition(":")
    if want != point:
        return
    if count and int(count) != counter:
        return
    path = marker or os.environ.get("SNAPVAULT_TEST_MARKER")
    if path:
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
        except OSError:
            pass
    os.kill(os.getpid(), signal.SIGSTOP)