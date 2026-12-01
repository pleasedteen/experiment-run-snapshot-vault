"""Packed content carriers for many small blobs.

A pack is a self-describing binary container holding several content-addressed
records in one file, so archiving many small files costs one carrier (plus one
rebuildable index) instead of one inode per blob and one reference file per
blob.

On-disk layout::

    packs/<id[:2]>/<id>.pack     # the carrier, name == sha256 of its bytes
    packs/<id[:2]>/<id>.idx      # JSON offset index, fully rebuildable from .pack

Pack byte format::

    magic  b"SP1\\n" (4 bytes)
    record = uint64 BE length, 32-byte sha256 of the data, then `length` bytes

The embedded per-record digest means a single-file restore reads and verifies
only its own record; corruption of another record in the same carrier does not
affect it.  The index is derived state: if it is missing or damaged it is
rebuilt by scanning the pack, and a structurally damaged pack is reported
rather than silently collected around.
"""
from __future__ import annotations

import hashlib
import json
import os
import struct

from .util import (
    CHUNK,
    CorruptObject,
    VaultError,
    fsync_dir,
    new_id,
    pretty_json,
    unlink_quiet,
    write_atomic,
)

PACKS_DIR = "packs"
PACK_MAGIC = b"SP1\n"
_LEN = struct.Struct(">Q")
HEADER_SIZE = _LEN.size + hashlib.sha256().digest_size  # 8 + 32
IDX_SUFFIX = ".idx"
PACK_SUFFIX = ".pack"
TMP_PREFIX = ".tmp-"

# Blobs at most this size are packed; larger ones stay as loose objects so a
# single huge file never has to be rewritten when a pack is compacted.
SMALL_BLOB_MAX = 1024 * 1024
# A pack is rolled once its payload reaches this size (best effort).
PACK_TARGET_CAP = 4 * 1024 * 1024


class CorruptPack(VaultError):
    """A pack carrier is structurally damaged or fails its digest checks."""

    def __init__(self, pack_id: str, detail: str = ""):
        self.pack_id = pack_id
        super().__init__(f"corrupt pack {pack_id}" + (f": {detail}" if detail else ""))


def _index_path(pack_path: str) -> str:
    return pack_path + IDX_SUFFIX


def scan_pack(pack_path: str) -> dict:
    """Stream a pack once, validating every record and building its index.

    Raises CorruptPack on any structural damage or record-digest mismatch.
    """
    pack_id = os.path.basename(pack_path)[: -len(PACK_SUFFIX)]
    entries = []
    overall = hashlib.sha256()
    try:
        size = os.path.getsize(pack_path)
        with open(pack_path, "rb") as fh:
            magic = fh.read(len(PACK_MAGIC))
            if magic != PACK_MAGIC:
                raise CorruptPack(pack_id, "bad magic")
            overall.update(magic)
            offset = len(PACK_MAGIC)
            while offset < size:
                header = fh.read(HEADER_SIZE)
                if len(header) != HEADER_SIZE:
                    raise CorruptPack(pack_id, "truncated record header")
                (length,) = _LEN.unpack(header[: _LEN.size])
                embedded = header[_LEN.size:]
                overall.update(header)
                h = hashlib.sha256()
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(CHUNK, remaining))
                    if not chunk:
                        raise CorruptPack(pack_id, "truncated record data")
                    h.update(chunk)
                    overall.update(chunk)
                    remaining -= len(chunk)
                if h.digest() != embedded:
                    raise CorruptPack(pack_id, "record digest mismatch")
                entries.append(
                    {
                        "sha256": embedded.hex(),
                        "offset": offset,
                        "size": length,
                    }
                )
                offset += HEADER_SIZE + length
            if offset != size:
                raise CorruptPack(pack_id, "trailing bytes after last record")
    except CorruptPack:
        raise
    except OSError as exc:
        raise CorruptPack(pack_id, f"unreadable: {exc}")
    digest = overall.hexdigest()
    if digest != pack_id:
        raise CorruptPack(pack_id, "carrier digest mismatch")
    return {
        "format": 1,
        "kind": "snapvault-pack-index",
        "pack": pack_id,
        "pack_sha256": digest,
        "count": len(entries),
        "entries": entries,
    }


def _read_index_doc(pack_path: str) -> dict | None:
    path = _index_path(pack_path)
    try:
        with open(path, "rb") as fh:
            doc = json.loads(fh.read())
    except (FileNotFoundError, OSError, ValueError):
        return None
    if not isinstance(doc, dict) or doc.get("kind") != "snapvault-pack-index":
        return None
    if doc.get("pack") != os.path.basename(pack_path)[: -len(PACK_SUFFIX)]:
        return None
    entries = doc.get("entries")
    if not isinstance(entries, list) or not entries:
        return None
    for e in entries:
        if (
            not isinstance(e, dict)
            or not isinstance(e.get("sha256"), str)
            or len(e["sha256"]) != 64
            or not isinstance(e.get("offset"), int)
            or not isinstance(e.get("size"), int)
        ):
            return None
    return doc


class PackStore:
    """Manages pack carriers and the blob -> carrier lookup."""

    def __init__(self, root: str):
        self.root = root
        os.makedirs(root, exist_ok=True)
        self._indexes: dict[str, dict] | None = None
        self._problems: list[str] = []

    def invalidate(self) -> None:
        self._indexes = None
        self._problems = []

    # -- discovery / indexing ---------------------------------------------
    def _load(self) -> dict[str, dict]:
        if self._indexes is not None:
            return self._indexes
        indexes: dict[str, dict] = {}
        self._problems = []
        try:
            fans = os.listdir(self.root)
        except FileNotFoundError:
            self._indexes = indexes
            return indexes
        for fan in fans:
            fan_dir = os.path.join(self.root, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            for name in os.listdir(fan_dir):
                if not name.endswith(PACK_SUFFIX):
                    continue
                pack_path = os.path.join(fan_dir, name)
                pack_id = name[: -len(PACK_SUFFIX)]
                doc = _read_index_doc(pack_path)
                if doc is None:
                    # Derived index missing/damaged: rebuild from the carrier.
                    try:
                        doc = scan_pack(pack_path)
                    except CorruptPack as exc:
                        self._problems.append(str(exc))
                        continue
                    write_atomic(_index_path(pack_path), pretty_json(doc))
                else:
                    # Cheap structural sanity check of the carrier boundaries.
                    expected_size = doc["entries"][-1]["offset"] + doc["entries"][-1]["size"] + HEADER_SIZE
                    try:
                        if os.path.getsize(pack_path) != expected_size:
                            doc = scan_pack(pack_path)
                            write_atomic(_index_path(pack_path), pretty_json(doc))
                    except OSError:
                        pass
                indexes[pack_id] = doc
        self._indexes = indexes
        return indexes

    @property
    def problems(self) -> list[str]:
        self._load()
        return list(self._problems)

    def check_packs(self) -> list[str]:
        """Fully scan every carrier (all record digests + carrier digest).

        Populates and returns the list of damaged-pack descriptions.  Used by
        gc before any destructive step so a damaged carrier is never silently
        deleted or compacted around.
        """
        self._load()
        for fan in self._pack_paths():
            try:
                scan_pack(fan)
            except CorruptPack as exc:
                msg = str(exc)
                if msg not in self._problems:
                    self._problems.append(msg)
        return list(self._problems)

    def _pack_paths(self) -> list[str]:
        out: list[str] = []
        try:
            fans = os.listdir(self.root)
        except FileNotFoundError:
            return out
        for fan in fans:
            fan_dir = os.path.join(self.root, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            for name in os.listdir(fan_dir):
                if name.endswith(PACK_SUFFIX):
                    out.append(os.path.join(fan_dir, name))
        return sorted(out)

    def iter_packs(self):
        """Yield (pack_id, pack_path, index_doc)."""
        for pack_id, doc in self._load().items():
            yield pack_id, self.pack_path(pack_id), doc

    def pack_path(self, pack_id: str) -> str:
        return os.path.join(self.root, pack_id[:2], pack_id + PACK_SUFFIX)

    def find(self, sha: str) -> tuple[str, dict] | None:
        """Return (pack_id, entry) describing where *sha* lives, or None."""
        for pack_id, doc in self._load().items():
            for e in doc["entries"]:
                if e["sha256"] == sha:
                    return pack_id, e
        return None

    def contains(self, sha: str) -> bool:
        return self.find(sha) is not None

    def all_shas(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for _pack_id, doc in self._load().items():
            for e in doc["entries"]:
                out[e["sha256"]] = e["size"]
        return out

    # -- reading -----------------------------------------------------------
    def span_verify(self, pack_id: str, entry: dict) -> None:
        """Read and verify just one record; never touches other records."""
        pack_path = self.pack_path(pack_id)
        expected = entry["sha256"]
        try:
            with open(pack_path, "rb") as fh:
                fh.seek(entry["offset"])
                header = fh.read(HEADER_SIZE)
                if len(header) != HEADER_SIZE:
                    raise CorruptObject(expected, "truncated pack record")
                (length,) = _LEN.unpack(header[: _LEN.size])
                embedded = header[_LEN.size:].hex()
                if length != entry["size"] or embedded != expected:
                    raise CorruptObject(expected, "pack record header mismatch")
                h = hashlib.sha256()
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(CHUNK, remaining))
                    if not chunk:
                        raise CorruptObject(expected, "truncated pack record")
                    h.update(chunk)
                    remaining -= len(chunk)
                if h.hexdigest() != expected:
                    raise CorruptObject(expected, "digest mismatch")
        except FileNotFoundError:
            raise CorruptObject(expected, "missing pack carrier")
        except OSError as exc:
            raise CorruptObject(expected, f"pack read failed: {exc}")

    def open_span(self, pack_id: str, entry: dict):
        """Open the carrier positioned at the record's data bytes.

        Returns a binary file handle; the caller reads exactly entry['size']
        bytes.  The header is validated before positioning.
        """
        pack_path = self.pack_path(pack_id)
        fh = open(pack_path, "rb")
        try:
            fh.seek(entry["offset"])
            header = fh.read(HEADER_SIZE)
            if len(header) != HEADER_SIZE:
                fh.close()
                raise CorruptObject(entry["sha256"], "truncated pack record")
            (length,) = _LEN.unpack(header[: _LEN.size])
            embedded = header[_LEN.size:].hex()
            if length != entry["size"] or embedded != entry["sha256"]:
                fh.close()
                raise CorruptObject(entry["sha256"], "pack record header mismatch")
        except BaseException:
            fh.close()
            raise
        return fh

    # -- writing -----------------------------------------------------------
    def write_pack(self, records: list[tuple[str, str]]) -> str:
        """Pack (sha, source_path) pairs into a new carrier.

        Returns the pack id (== digest of the carrier bytes).  Idempotent: if
        a carrier with identical bytes already exists nothing is rewritten.
        Records are stored in sha order so the same input set always produces
        the same carrier.
        """
        records = sorted(records, key=lambda r: r[0])
        tmp = os.path.join(self.root, TMP_PREFIX + new_id())
        overall = hashlib.sha256()
        entries = []
        try:
            with open(tmp, "wb") as out:
                out.write(PACK_MAGIC)
                overall.update(PACK_MAGIC)
                offset = len(PACK_MAGIC)
                for sha, source in records:
                    st = os.stat(source)
                    length = st.st_size
                    entries.append({"sha256": sha, "offset": offset, "size": length})
                    header = _LEN.pack(length) + bytes.fromhex(sha)
                    out.write(header)
                    overall.update(header)
                    with open(source, "rb") as src:
                        while True:
                            chunk = src.read(CHUNK)
                            if not chunk:
                                break
                            out.write(chunk)
                            overall.update(chunk)
                    offset += HEADER_SIZE + length
                out.flush()
                os.fsync(out.fileno())
            pack_id = overall.hexdigest()
            fan_dir = os.path.join(self.root, pack_id[:2])
            os.makedirs(fan_dir, exist_ok=True)
            final = self.pack_path(pack_id)
            if not os.path.exists(final):
                os.replace(tmp, final)
                fsync_dir(fan_dir)
            else:
                unlink_quiet(tmp)
            doc = {
                "format": 1,
                "kind": "snapvault-pack-index",
                "pack": pack_id,
                "pack_sha256": pack_id,
                "count": len(entries),
                "entries": entries,
            }
            idx_path = _index_path(final)
            if not os.path.exists(idx_path):
                write_atomic(idx_path, pretty_json(doc))
        finally:
            unlink_quiet(tmp)
        self.invalidate()
        return pack_id

    def delete_pack(self, pack_id: str) -> None:
        pack_path = self.pack_path(pack_id)
        unlink_quiet(pack_path)
        unlink_quiet(_index_path(pack_path))
        fan_dir = os.path.join(self.root, pack_id[:2])
        try:
            if os.path.isdir(fan_dir) and not os.listdir(fan_dir):
                os.rmdir(fan_dir)
        except OSError:
            pass
        self.invalidate()

    def sweep_tmp(self) -> int:
        """Remove leftover temp carriers from writers that died mid-write."""
        removed = 0
        try:
            names = os.listdir(self.root)
        except FileNotFoundError:
            return 0
        for name in names:
            if name.startswith(TMP_PREFIX):
                unlink_quiet(os.path.join(self.root, name))
                removed += 1
        return removed

    def sweep_orphan_indexes(self) -> int:
        """Remove .idx files whose carrier is gone (a crash left them behind)."""
        removed = 0
        try:
            fans = os.listdir(self.root)
        except FileNotFoundError:
            return 0
        for fan in fans:
            fan_dir = os.path.join(self.root, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            for name in os.listdir(fan_dir):
                if not name.endswith(IDX_SUFFIX):
                    continue
                carrier = os.path.join(fan_dir, name[: -len(IDX_SUFFIX)] + PACK_SUFFIX)
                if not os.path.exists(carrier):
                    unlink_quiet(os.path.join(fan_dir, name))
                    removed += 1
        return removed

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


def plan_packing(staged: dict[str, str]) -> tuple[list[list[tuple[str, str]]], list[str]]:
    """Split staged {sha: path} into pack batches and loose (large) shas."""
    batches: list[list[tuple[str, str]]] = []
    current: list[tuple[str, str]] = []
    current_size = 0
    loose: list[str] = []
    for sha, path in sorted(staged.items()):
        size = os.path.getsize(path)
        if size > SMALL_BLOB_MAX:
            loose.append(sha)
            continue
        if current and current_size + size > PACK_TARGET_CAP:
            batches.append(current)
            current = []
            current_size = 0
        current.append((sha, path))
        current_size += size
    if current:
        batches.append(current)
    return batches, loose
