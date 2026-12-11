"""Sequential write-log import for block-overwritten acquisition images.

The importer turns each complete log batch into an ordinary snapvault version
whose manifest describes one logical image as an ordered list of fixed-size
content-addressed blocks.  Only blocks changed by a batch are newly stored;
all unchanged blocks are shared with every earlier and later version through
the global object store.

Version ids are deterministic for a log import and batch ordinal.  Replaying the
same log after a killed process therefore publishes no duplicate version ids:
committed batches are recognized and reused, while a batch without commit.json
is rebuilt atomically.  A copy of the log and a session record are kept under
``<repo>/imports`` so a replay can continue after the original source directory
has gone offline.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import struct
from dataclasses import dataclass, field
from typing import Any

from .objects import (
    COMMIT_NAME,
    DEFAULT_BLOCK_SIZE,
    Entry,
    Staging,
    build_manifest,
    load_manifest,
    read_json_file,
    write_version_dir,
)
from .store import Repository, VersionMeta, current_proc_start
from .util import (
    CHUNK,
    NotFoundError,
    UsageError,
    VaultError,
    canonical_json,
    fsync_dir,
    now_iso,
    pretty_json,
    test_pause,
    write_atomic,
)

LOG_MAGIC = b"SNAPVAULT-WRITE-LOG-1\n"
BATCH_TAG = ord("B")
END_TAG = ord("E")

_PAYLOAD_KEYS = (
    "data",
    "bytes",
    "payload",
    "content",
    "value",
    "chunk",
)
_HEX_KEYS = ("data_hex", "hex", "payload_hex", "bytes_hex", "hex_data")
_BASE64_KEYS = ("data_base64", "base64", "payload_base64", "b64", "base64_data")
_PATH_KEYS = ("data_path", "data_file", "payload_path", "file_path", "path", "file", "filename", "page", "page_path")
_OFFSET_KEYS = ("offset", "byte_offset", "start", "address", "addr", "pos", "position", "disk_offset")
_BATCH_KEYS = (
    "batch_id",
    "batch",
    "batch_name",
    "batch_index",
    "batch_no",
    "batch_number",
    "batch_sequence",
    "batch_seq",
    "batchIndex",
    "batchNo",
)


@dataclass
class WriteRecord:
    offset: int
    data: bytes
    source: str | None = None


@dataclass
class Batch:
    sequence: int
    batch_id: str
    writes: list[WriteRecord] = field(default_factory=list)


@dataclass
class WriteLog:
    batches: list[Batch]
    digest: str
    format: str


@dataclass
class ImageState:
    path: str
    size: int
    block_size: int
    blocks: list[str]
    sha256: str | None = None


@dataclass
class ImportLogResult:
    import_id: str
    log_sha256: str
    log_format: str
    batch_count: int
    baseline: VersionMeta | None
    versions: list[VersionMeta]
    skipped: list[str]
    image_name: str
    image_size: int
    block_size: int
    block_count: int
    new_block_count: int
    journal_dir: str

    @property
    def version_ids(self) -> list[str]:
        return [v.id for v in self.versions]


# ---------------------------------------------------------------------------
# Log parsing
# ---------------------------------------------------------------------------

def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _safe_identifier(value: str, default: str = "import") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", str(value)).strip(".-_")
    return cleaned[:64] or default


def _is_hex_text(text: str) -> bool:
    compact = re.sub(r"\s+", "", text)
    return bool(compact) and len(compact) % 2 == 0 and re.fullmatch(r"[0-9a-fA-F]+", compact) is not None


def _decode_text_payload(text: str, encoding: str | None = None) -> bytes:
    enc = (encoding or "").strip().lower().replace("_", "-")
    compact = re.sub(r"\s+", "", text)
    if enc in ("hex", "hexadecimal"):
        return bytes.fromhex(compact)
    if enc in ("base64", "b64"):
        return base64.b64decode(compact, validate=True)
    if enc in ("utf-8", "utf8", "text", "raw"):
        return text.encode("utf-8")
    if _is_hex_text(text):
        return bytes.fromhex(compact)
    try:
        decoded = base64.b64decode(compact, validate=True)
        # A short ordinary string can occasionally look like unpadded base64;
        # validate=True and the padding rules make this safe for real logs.
        if compact.endswith("=") or len(compact) % 4 == 0:
            return decoded
    except (ValueError, TypeError):
        pass
    return text.encode("utf-8")


def _read_path_payload(value: str, source_dir: str | None) -> bytes:
    path = os.path.expanduser(os.fspath(value))
    if source_dir and not os.path.isabs(path):
        path = os.path.join(source_dir, path)
    with open(path, "rb") as fh:
        return fh.read()


def _payload_from_value(value: Any, source_dir: str | None, encoding: str | None = None) -> bytes:
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, int):
        return bytes([value & 0xFF])
    if isinstance(value, list):
        if all(isinstance(x, int) for x in value):
            return bytes(int(x) & 0xFF for x in value)
        if len(value) == 2 and isinstance(value[0], int) and isinstance(value[1], (str, bytes)):
            payload = value[1]
            return payload if isinstance(payload, bytes) else _payload_from_value(payload, source_dir, encoding)
    if isinstance(value, dict):
        for key in _HEX_KEYS:
            if key in value:
                return bytes.fromhex(re.sub(r"\s+", "", str(value[key])))
        for key in _BASE64_KEYS:
            if key in value:
                return base64.b64decode(str(value[key]), validate=True)
        for key in _PATH_KEYS:
            if key in value:
                return _read_path_payload(str(value[key]), source_dir)
        for key in _PAYLOAD_KEYS:
            if key in value:
                return _payload_from_value(value[key], source_dir, value.get("encoding") or encoding)
    if isinstance(value, str):
        for key_encoding in (encoding,):
            return _decode_text_payload(value, key_encoding)
    raise VaultError(f"unsupported write payload type: {type(value).__name__}")


def _first_mapping(obj: dict, keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in obj and obj[key] is not None:
            return obj[key]
    return None


def parse_write_record(obj: Any, source_dir: str | None = None, default_encoding: str | None = None) -> WriteRecord:
    if isinstance(obj, (list, tuple)):
        if len(obj) < 2:
            raise VaultError("write record must contain offset and data")
        offset = int(obj[0])
        data = _payload_from_value(obj[1], source_dir, default_encoding)
        return WriteRecord(offset=offset, data=data)
    if not isinstance(obj, dict):
        raise VaultError("write record must be an object")

    range_obj = obj.get("range")
    offset_value = _first_mapping(obj, _OFFSET_KEYS)
    if offset_value is None and isinstance(range_obj, dict):
        offset_value = _first_mapping(range_obj, _OFFSET_KEYS + ("length",))
    if offset_value is None:
        raise VaultError("write record is missing offset")
    offset = int(str(offset_value), 0) if isinstance(offset_value, str) and offset_value.startswith(("0x", "-0x")) else int(offset_value)

    encoding = obj.get("encoding") or obj.get("data_encoding") or default_encoding
    data: bytes | None = None
    source = None

    for key in _HEX_KEYS:
        if key in obj:
            data = bytes.fromhex(re.sub(r"\s+", "", str(obj[key])))
            break
    if data is None:
        for key in _BASE64_KEYS:
            if key in obj:
                data = base64.b64decode(str(obj[key]), validate=True)
                break
    if data is None:
        for key in _PATH_KEYS:
            if key in obj:
                source = str(obj[key])
                data = _read_path_payload(source, source_dir)
                break
    if data is None:
        for key in _PAYLOAD_KEYS:
            if key in obj:
                data = _payload_from_value(obj[key], source_dir, encoding)
                break
    if data is None:
        raise VaultError(f"write record at offset {offset} has no payload")

    length_value = obj.get("length") or obj.get("size") or obj.get("byte_length")
    if length_value is not None and int(length_value) != len(data):
        # Do not silently truncate; callers validate against the image bounds.
        raise VaultError(
            f"write at offset {offset}: declared length {length_value} does not match payload {len(data)}"
        )
    return WriteRecord(offset=offset, data=data, source=source)


def _batch_from_dict(obj: dict, source_dir: str | None, ordinal: int) -> Batch:
    raw_writes = None
    for key in ("writes", "write_records", "records", "operations", "ops", "ranges", "patches", "items", "write"):
        if key in obj and isinstance(obj[key], list):
            raw_writes = obj[key]
            break
    if raw_writes is None and any(key in obj for key in _OFFSET_KEYS):
        raw_writes = [obj]
    if raw_writes is None:
        raw_writes = []

    default_encoding = obj.get("encoding") or obj.get("data_encoding")
    writes = [parse_write_record(w, source_dir, default_encoding) for w in raw_writes]
    batch_id = str(
        obj.get("batch_id")
        or obj.get("id")
        or obj.get("name")
        or obj.get("batch")
        or f"batch-{ordinal:04d}"
    )
    return Batch(sequence=ordinal, batch_id=batch_id, writes=writes)


def _batches_from_objects(objects: list[Any], source_dir: str | None) -> list[Batch]:
    batches: list[Batch] = []
    standalone: list[dict] = []
    current_marker_id: str | None = None

    for obj in objects:
        if not isinstance(obj, dict):
            continue
        obj_type = str(obj.get("type", "")).lower()
        if obj_type in ("batch", "batch-start", "batch_start", "batch_begin") and not any(
            k in obj for k in ("writes", "records", "operations", "ranges", "patches")
        ):
            current_marker_id = str(obj.get("id") or obj.get("batch_id") or f"batch-{len(batches)+1:04d}")
            batches.append(Batch(sequence=len(batches) + 1, batch_id=current_marker_id, writes=[]))
            continue
        if any(k in obj for k in ("writes", "write_records", "operations", "ranges", "patches")):
            batches.append(_batch_from_dict(obj, source_dir, len(batches) + 1))
            continue
        if any(k in obj for k in _OFFSET_KEYS) and any(k in obj for k in _PAYLOAD_KEYS + _HEX_KEYS + _BASE64_KEYS + _PATH_KEYS):
            rec = obj
            key = next((str(rec[k]) for k in _BATCH_KEYS if rec.get(k) is not None), None)
            if key is not None and batches and str(batches[-1].batch_id) == key:
                batches[-1].writes.append(parse_write_record(rec, source_dir))
            elif key is not None:
                # Group later after all objects are seen; retain marker context.
                rec["_group_key"] = key
                standalone.append(rec)
            elif current_marker_id and batches:
                batches[-1].writes.append(parse_write_record(rec, source_dir))
            else:
                standalone.append(rec)

    if standalone:
        groups: dict[str, list[dict]] = {}
        order: list[str] = []
        for rec in standalone:
            key = rec.pop("_group_key", None) or f"group-{len(order)+1:04d}"
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(rec)
        for key in order:
            batches.append(
                Batch(
                    sequence=len(batches) + 1,
                    batch_id=key,
                    writes=[parse_write_record(r, source_dir) for r in groups[key]],
                )
            )
    return batches


def _parse_json_text(text: str, source_dir: str | None) -> list[Batch]:
    stripped = text.lstrip()
    if stripped.startswith(("{", "[")):
        try:
            doc = json.loads(text)
            if isinstance(doc, list):
                objects = doc
            elif isinstance(doc, dict):
                for key in ("batches", "write_batches", "entries", "logs"):
                    if isinstance(doc.get(key), list):
                        objects = doc[key]
                        break
                else:
                    objects = [doc]
            else:
                objects = []
            batches = _batches_from_objects(objects, source_dir)
            if batches:
                return batches
        except (ValueError, TypeError):
            pass

    batches: list[Batch] = []
    objects: list[Any] = []
    for line_number, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            obj = json.loads(line)
            objects.append(obj)
        except ValueError:
            batches.extend(_parse_text_line(line, line_number, source_dir))
    if objects:
        batches.extend(_batches_from_objects(objects, source_dir))
    return batches


_TEXT_BATCH_RE = re.compile(r"^\s*(?:batch|b)\s*(?:(?:id|name)\s*[=:]\s*)?[\"']?([^\s\"']+)[\"']?\s*$", re.I)
_TEXT_WRITE_RE = re.compile(
    r"^\s*(?:(?:offset|off|start|addr(?:ess)?)\s*[=:]\s*)?"
    r"(?P<offset>0x[0-9a-fA-F]+|\d+)\s+"
    r"(?:(?:length|len|size)\s*[=:]\s*)?"
    r"(?P<length>\d+)?\s*"
    r"(?:(?::|=)\s*)?"
    r"(?P<hex>[0-9a-fA-F]+)\s*$",
    re.I,
)


def _parse_text_line(line: str, line_number: int, source_dir: str | None) -> list[Batch]:
    marker = _TEXT_BATCH_RE.match(line)
    if marker and not _TEXT_WRITE_RE.match(line):
        return [Batch(sequence=line_number, batch_id=marker.group(1), writes=[])]
    match = _TEXT_WRITE_RE.match(line)
    if match:
        offset_text = match.group("offset")
        offset = int(offset_text, 16) if offset_text.startswith("0x") else int(offset_text)
        hex_data = match.group("hex")
        data = bytes.fromhex(hex_data)
        length = match.group("length")
        if length is not None and int(length) != len(data):
            raise VaultError(f"text log line {line_number}: length mismatch")
        # A bare write line has no batch boundary; callers normally use JSON or
        # the binary format for multi-batch logs.  Keep it as one ordinal batch.
        return [Batch(sequence=line_number, batch_id=f"line-{line_number}", writes=[WriteRecord(offset, data)])]
    raise VaultError(f"unrecognized write-log line {line_number}: {line[:120]!r}")


def parse_binary_log(data: bytes) -> list[Batch]:
    if not data.startswith(LOG_MAGIC):
        raise VaultError("not a SNAPVAULT binary write log")
    pos = len(LOG_MAGIC)
    batches: list[Batch] = []
    while pos < len(data):
        tag = data[pos]
        pos += 1
        if tag == END_TAG:
            break
        if tag != BATCH_TAG:
            raise VaultError(f"invalid write-log frame tag 0x{tag:02x} at byte {pos - 1}")
        sequence = struct.unpack_from(">I", data, pos)[0]
        pos += 4
        id_len = struct.unpack_from(">H", data, pos)[0]
        pos += 2
        batch_id = data[pos : pos + id_len].decode("utf-8")
        pos += id_len
        write_count = struct.unpack_from(">I", data, pos)[0]
        pos += 4
        writes: list[WriteRecord] = []
        for _ in range(write_count):
            offset = struct.unpack_from(">Q", data, pos)[0]
            pos += 8
            length = struct.unpack_from(">I", data, pos)[0]
            pos += 4
            payload = data[pos : pos + length]
            if len(payload) != length:
                raise VaultError("truncated write-log record payload")
            pos += length
            writes.append(WriteRecord(offset=offset, data=payload))
        batches.append(Batch(sequence=sequence or len(batches) + 1, batch_id=batch_id, writes=writes))
    batches.sort(key=lambda b: b.sequence)
    for i, batch in enumerate(batches, 1):
        batch.sequence = i
    return batches


def parse_log_bytes(data: bytes, log_format: str = "auto", source_dir: str | None = None) -> WriteLog:
    digest = _sha256_bytes(data)
    fmt = (log_format or "auto").lower()
    if fmt == "binary" or data.startswith(LOG_MAGIC):
        batches = parse_binary_log(data)
        return WriteLog(batches, digest, "binary")
    text = data.decode("utf-8-sig", errors="replace")
    if fmt == "text":
        batches: list[Batch] = []
        for i, line in enumerate(text.splitlines(), 1):
            if line.strip() and not line.strip().startswith("#"):
                batches.extend(_parse_text_line(line, i, source_dir))
        # Text line batches are each one line; renumber in delivery order.
        for i, batch in enumerate(batches, 1):
            batch.sequence = i
        return WriteLog(batches, digest, "text")
    if fmt in ("json", "jsonl", "auto"):
        batches = _parse_json_text(text, source_dir)
        if batches:
            for i, batch in enumerate(batches, 1):
                batch.sequence = i
            return WriteLog(batches, digest, "json")
        if fmt == "json":
            raise VaultError("write log is not valid JSON/JSONL")
    # Last resort: parse as text records.
    batches = []
    for i, line in enumerate(text.splitlines(), 1):
        if line.strip() and not line.strip().startswith("#"):
            batches.extend(_parse_text_line(line, i, source_dir))
    for i, batch in enumerate(batches, 1):
        batch.sequence = i
    if not batches:
        raise VaultError("write log contains no batches")
    return WriteLog(batches, digest, "text")


def _digest_directory(path: str) -> str:
    h = hashlib.sha256()
    for base, dirs, files in os.walk(path):
        dirs.sort()
        for name in sorted(files):
            full = os.path.join(base, name)
            rel = os.path.relpath(full, path).replace(os.sep, "/")
            h.update(rel.encode("utf-8"))
            with open(full, "rb") as fh:
                while True:
                    chunk = fh.read(CHUNK)
                    if not chunk:
                        break
                    h.update(chunk)
    return h.hexdigest()


def parse_log_path(path: str, log_format: str = "auto") -> WriteLog:
    if os.path.isdir(path):
        manifest_path = None
        for name in ("log.json", "batches.json", "write-log.json", "manifest.json"):
            candidate = os.path.join(path, name)
            if os.path.isfile(candidate):
                manifest_path = candidate
                break
        if manifest_path is not None:
            doc = read_json_file(manifest_path)
            referenced = doc.get("log") or doc.get("log_file") or doc.get("path") if isinstance(doc, dict) else None
            if referenced:
                ref_path = str(referenced)
                if not os.path.isabs(ref_path):
                    ref_path = os.path.join(path, ref_path)
                return parse_log_path(ref_path, log_format)
            data = open(manifest_path, "rb").read()
            wl = parse_log_bytes(data, log_format, path)
            wl.format = "json-directory"
            return wl
        batches: list[Batch] = []
        for name in sorted(os.listdir(path)):
            full = os.path.join(path, name)
            if not os.path.isfile(full):
                continue
            suffix = name.lower().rsplit(".", 1)[-1] if "." in name else ""
            if suffix in ("json", "jsonl", "log", "txt"):
                wl = parse_log_bytes(open(full, "rb").read(), log_format, path)
                batches.extend(wl.batches)
            elif suffix in ("bin", "page", "raw", "img"):
                # A raw page file may carry its offset in the file name.
                m = re.search(r"(?:offset|off|page|block)[-_]?(\d+)", name, re.I)
                offset = int(m.group(1)) * DEFAULT_BLOCK_SIZE if m and "page" in name.lower() else int(m.group(1)) if m else 0
                batches.append(Batch(len(batches) + 1, name, [WriteRecord(offset, open(full, "rb").read(), full)]))
        for i, batch in enumerate(batches, 1):
            batch.sequence = i
        if not batches:
            raise VaultError(f"write-log directory contains no usable logs: {path}")
        return WriteLog(batches, _digest_directory(path), "directory")
    with open(path, "rb") as fh:
        data = fh.read()
    return parse_log_bytes(data, log_format, os.path.dirname(os.path.abspath(path)))


# ---------------------------------------------------------------------------
# Import journal (durable replay identity)
# ---------------------------------------------------------------------------

def journal_directory(repo: Repository, import_id: str) -> str:
    return os.path.join(repo.imports_root, _safe_identifier(import_id, "import"))


def save_session(repo: Repository, session: dict) -> str:
    jdir = journal_directory(repo, session["import_id"])
    os.makedirs(jdir, exist_ok=True)
    session["updated_at"] = now_iso()
    write_atomic(os.path.join(jdir, "session.json"), pretty_json(session))
    fsync_dir(repo.imports_root)
    return jdir


def load_session(repo: Repository, import_id: str) -> dict | None:
    path = os.path.join(journal_directory(repo, import_id), "session.json")
    try:
        doc = read_json_file(path)
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def _iter_sessions(repo: Repository):
    try:
        names = os.listdir(repo.imports_root)
    except FileNotFoundError:
        return
    for name in sorted(names):
        path = os.path.join(repo.imports_root, name, "session.json")
        if not os.path.isfile(path):
            continue
        try:
            doc = read_json_file(path)
        except (OSError, ValueError):
            continue
        if isinstance(doc, dict) and doc.get("import_id"):
            yield doc


def find_session_for_path(repo: Repository, log_path: str) -> dict | None:
    target = os.path.abspath(log_path)
    matches = [s for s in _iter_sessions(repo) if s.get("log_path") == target]
    if not matches:
        return None
    return max(matches, key=lambda s: str(s.get("updated_at", "")))


def find_session_by_log_sha(repo: Repository, digest: str) -> dict | None:
    matches = [s for s in _iter_sessions(repo) if s.get("log_sha256") == digest]
    return max(matches, key=lambda s: str(s.get("updated_at", ""))) if matches else None


def cache_log_bytes(repo: Repository, import_id: str, data: bytes) -> str:
    jdir = journal_directory(repo, import_id)
    os.makedirs(jdir, exist_ok=True)
    path = os.path.join(jdir, "log.bin")
    write_atomic(path, data)
    fsync_dir(jdir)
    return path


# ---------------------------------------------------------------------------
# Block image state and publication
# ---------------------------------------------------------------------------

def state_from_version(version: VersionMeta, image_name: str | None = None) -> ImageState:
    entries = load_manifest(version.dir, version.manifest_sha)
    candidates = [e for e in entries if e.blocks and (image_name is None or e.path == image_name)]
    if not candidates:
        candidates = [e for e in entries if e.blocks]
    if not candidates:
        raise VaultError(f"version {version.id} does not contain a block-backed image")
    entry = candidates[0]
    return ImageState(
        path=entry.path,
        size=entry.size,
        block_size=entry.block_size or DEFAULT_BLOCK_SIZE,
        blocks=list(entry.blocks or []),
        sha256=entry.sha256,
    )


def stage_block_bytes(staging: Staging, sha: str, data: bytes) -> str:
    incoming = staging.incoming_path()
    with open(incoming, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    staging.pin(sha)
    return staging.adopt(incoming, sha)


def _read_exact_block(repo: Repository, sha: str, size: int) -> bytes:
    path = repo.blobs.path(sha)
    try:
        with open(path, "rb") as fh:
            data = fh.read(size)
    except FileNotFoundError as exc:
        raise VaultError(f"required image block {sha} is missing from the object store") from exc
    if len(data) != size:
        raise VaultError(f"image block {sha} has size {len(data)}, expected {size}")
    return data


def hash_image_state(repo: Repository, state: ImageState) -> str:
    h = hashlib.sha256()
    total = 0
    for i, sha in enumerate(state.blocks):
        size = min(state.block_size, state.size - i * state.block_size)
        data = _read_exact_block(repo, sha, size)
        h.update(data)
        total += len(data)
    if total != state.size:
        raise VaultError(f"block map assembles to {total} bytes, expected image size {state.size}")
    return h.hexdigest()


def _validate_write(batch: Batch, write: WriteRecord, image_size: int) -> None:
    if write.offset < 0:
        raise VaultError(f"batch {batch.batch_id}: negative write offset {write.offset}")
    end = write.offset + len(write.data)
    if end > image_size:
        raise VaultError(
            f"batch {batch.batch_id}: write [{write.offset}, {end}) exceeds image size {image_size}"
        )


def apply_batch_writes(
    repo: Repository,
    state: ImageState,
    batch: Batch,
    staging: Staging,
) -> tuple[ImageState, dict[str, str], int]:
    blocks = list(state.blocks)
    block_size = state.block_size
    touched: dict[int, list[WriteRecord]] = {}

    for write in batch.writes:
        _validate_write(batch, write, state.size)
        if not write.data:
            continue
        first = write.offset // block_size
        last = (write.offset + len(write.data) - 1) // block_size
        for index in range(first, last + 1):
            touched.setdefault(index, []).append(write)

    staged: dict[str, str] = {}
    new_block_count = 0
    for index in sorted(touched):
        block_start = index * block_size
        block_end = min(state.size, block_start + block_size)
        block_len = block_end - block_start
        old_sha = blocks[index]
        buffer = bytearray(_read_exact_block(repo, old_sha, block_len))

        for write in touched[index]:
            write_start = max(write.offset, block_start)
            write_end = min(write.offset + len(write.data), block_end)
            if write_end <= write_start:
                continue
            source_start = write_start - write.offset
            source_end = write_end - write.offset
            dest_start = write_start - block_start
            buffer[dest_start : dest_start + (write_end - write_start)] = write.data[source_start:source_end]

        data = bytes(buffer)
        sha = _sha256_bytes(data)
        blocks[index] = sha
        if sha != old_sha:
            staged_path = stage_block_bytes(staging, sha, data)
            repo.blobs.publish_file(staged_path, sha)
            staged[sha] = staged_path
            new_block_count += 1

    return ImageState(state.path, state.size, block_size, blocks), staged, new_block_count


def publish_base_image(
    repo: Repository,
    image_path: str,
    image_name: str,
    block_size: int,
    version_id: str,
    message: str = "imported base image",
) -> tuple[VersionMeta, ImageState]:
    if not os.path.isfile(image_path):
        raise NotFoundError(f"base image is not a regular file: {image_path}")
    image_size = os.path.getsize(image_path)
    if block_size <= 0:
        raise UsageError("block size must be positive")

    staging = Staging(repo.tmp_root, version_id, current_proc_start())
    try:
        blocks: list[str] = []
        image_hash = hashlib.sha256()
        with open(image_path, "rb") as fh:
            while True:
                block = fh.read(block_size)
                if not block:
                    break
                sha = _sha256_bytes(block)
                stage_block_bytes(staging, sha, block)
                repo.blobs.publish_file(staging.staged_path(sha), sha)
                blocks.append(sha)
                image_hash.update(block)

        entry = Entry(
            path=image_name,
            sha256=image_hash.hexdigest(),
            size=image_size,
            mode=0o644,
            blocks=blocks,
            block_size=block_size,
        )
        manifest, manifest_bytes = build_manifest(
            version_id,
            source=f"base-image:{os.path.abspath(image_path)}",
            message=message,
            entries=[entry],
            created_at=now_iso(),
            extra={"kind": "write-log-base", "image_name": image_name},
        )
        with repo.lock():
            for sha in blocks:
                staged_path = staging.staged_path(sha)
                if not repo.blobs.exists(sha) and os.path.exists(staged_path):
                    repo.blobs.publish_file(staged_path, sha)
            vdir = write_version_dir(
                repo.versions_root,
                manifest,
                manifest_bytes,
                write_legacy_refs=False,
                write_compact_refs=False,
            )
            commit = read_json_file(os.path.join(vdir, "commit.json"))
            version = VersionMeta(id=version_id, dir=vdir, commit=commit)
            repo.update_index_after_commit(version, {sha: {image_name} for sha in blocks})
        return version, ImageState(image_name, image_size, block_size, blocks, image_hash.hexdigest())
    finally:
        staging.cleanup()


def _commit_batch(
    repo: Repository,
    batch: Batch,
    import_id: str,
    log_digest: str,
    state: ImageState,
    image_sha: str,
    staged: dict[str, str],
) -> VersionMeta:
    vid = batch_version_id(import_id, batch.sequence)
    entry = Entry(
        path=state.path,
        sha256=image_sha,
        size=state.size,
        mode=0o644,
        blocks=list(state.blocks),
        block_size=state.block_size,
    )
    manifest, manifest_bytes = build_manifest(
        vid,
        source=f"write-log:{log_digest[:16]}",
        message=f"batch {batch.sequence}: {batch.batch_id}",
        entries=[entry],
        created_at=now_iso(),
        extra={
            "kind": "write-log-batch",
            "import_id": import_id,
            "log_sha256": log_digest,
            "batch_sequence": batch.sequence,
            "batch_id": batch.batch_id,
            "image_name": state.path,
        },
    )
    test_pause("before-commit", batch.sequence)
    with repo.lock():
        commit_path = os.path.join(repo.versions_root, vid, COMMIT_NAME)
        if os.path.isfile(commit_path):
            try:
                existing_commit = read_json_file(commit_path)
            except (OSError, ValueError):
                existing_commit = None
            if isinstance(existing_commit, dict) and existing_commit.get("id") == vid:
                # A concurrent/replayed run committed this deterministic batch
                # while this process was preparing it; keep the original commit.
                return VersionMeta(id=vid, dir=os.path.dirname(commit_path), commit=existing_commit)

        for sha, staged_path in staged.items():
            if not repo.blobs.exists(sha):
                repo.blobs.publish_file(staged_path, sha)
        vdir = write_version_dir(
            repo.versions_root,
            manifest,
            manifest_bytes,
            write_legacy_refs=False,
            write_compact_refs=False,
        )
        commit = read_json_file(os.path.join(vdir, "commit.json"))
        version = VersionMeta(id=vid, dir=vdir, commit=commit)
        refs = {sha: {state.path} for sha in state.blocks}
        repo.update_index_after_commit(version, refs)
    return version


def batch_version_id(import_id: str, sequence: int) -> str:
    width = max(4, len(str(max(1, sequence))))
    return f"{_safe_identifier(import_id, 'import')}-batch-{sequence:0{width}d}"


def base_version_id(import_id: str) -> str:
    return f"{_safe_identifier(import_id, 'import')}-base"


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def _resolve_log(
    repo: Repository,
    log: str | os.PathLike[str] | None,
    log_bytes: bytes | None,
    import_id: str | None,
    log_format: str,
) -> tuple[WriteLog, bytes | None, dict | None, str, str, str | None]:
    """Return (parsed log, cached bytes, session, import_id, journal dir, source dir)."""
    if log_bytes is not None:
        data = bytes(log_bytes)
        digest = _sha256_bytes(data)
        resolved_id = import_id or f"imp-{digest[:16]}"
        session = load_session(repo, resolved_id)
        jdir = journal_directory(repo, resolved_id)
        cache_log_bytes(repo, resolved_id, data)
        wl = parse_log_bytes(data, log_format, None)
        return wl, data, session, resolved_id, jdir, None

    if log is None:
        if not import_id:
            raise UsageError("a write-log path, stdin data, or --import-id is required")
        session = load_session(repo, import_id)
        if session is None:
            raise NotFoundError(f"no write-log import journal: {import_id}")
        jdir = journal_directory(repo, import_id)
        cached = os.path.join(jdir, "log.bin")
        if os.path.isfile(cached):
            data = open(cached, "rb").read()
            wl = parse_log_bytes(data, log_format, jdir)
            return wl, data, session, import_id, jdir, jdir
        log_dir = os.path.join(jdir, "log-dir")
        if os.path.isdir(log_dir):
            wl = parse_log_path(log_dir, log_format)
            return wl, None, session, import_id, jdir, log_dir
        raise NotFoundError(f"import journal {import_id} has no cached write log")

    path = os.path.abspath(os.fspath(log))
    if os.path.isfile(path):
        with open(path, "rb") as fh:
            data = fh.read()
        digest = _sha256_bytes(data)
        existing = find_session_by_log_sha(repo, digest)
        if existing is not None and import_id is None:
            resolved_id = str(existing["import_id"])
            session = existing
        else:
            resolved_id = import_id or f"imp-{digest[:16]}"
            session = load_session(repo, resolved_id)
        jdir = journal_directory(repo, resolved_id)
        cache_log_bytes(repo, resolved_id, data)
        source_dir = os.path.dirname(path)
        wl = parse_log_bytes(data, log_format, source_dir)
        return wl, data, session, resolved_id, jdir, source_dir

    if os.path.isdir(path):
        wl = parse_log_path(path, log_format)
        digest = wl.digest
        resolved_id = import_id or f"imp-{digest[:16]}"
        session = load_session(repo, resolved_id)
        jdir = journal_directory(repo, resolved_id)
        os.makedirs(jdir, exist_ok=True)
        cached_dir = os.path.join(jdir, "log-dir")
        if not os.path.exists(cached_dir):
            shutil.copytree(path, cached_dir)
            fsync_dir(jdir)
        return wl, None, session, resolved_id, jdir, path

    # The original path is offline/gone.  A durable journal may still replay it.
    if import_id:
        session = load_session(repo, import_id)
        if session is None:
            raise NotFoundError(f"no write-log import journal: {import_id}")
        resolved_id = import_id
    else:
        session = find_session_for_path(repo, path)
        if session is None:
            raise NotFoundError(f"write log path does not exist and no import journal matches: {path}")
        resolved_id = str(session["import_id"])
    jdir = journal_directory(repo, resolved_id)
    cached = os.path.join(jdir, "log.bin")
    if os.path.isfile(cached):
        data = open(cached, "rb").read()
        wl = parse_log_bytes(data, log_format, jdir)
        return wl, data, session, resolved_id, jdir, jdir
    cached_dir = os.path.join(jdir, "log-dir")
    if os.path.isdir(cached_dir):
        wl = parse_log_path(cached_dir, log_format)
        return wl, None, session, resolved_id, jdir, cached_dir
    raise NotFoundError(f"original write log is unavailable and journal {resolved_id} has no copy")


def import_write_log(
    repo: Repository,
    log: str | os.PathLike[str] | None = None,
    *,
    log_bytes: bytes | None = None,
    base_image: str | None = None,
    image_path: str | None = None,
    base_path: str | None = None,
    base_version: str | None = None,
    from_version: str | None = None,
    image_name: str | None = "image.bin",
    name: str | None = None,
    block_size: int | None = None,
    page_size: int | None = None,
    import_id: str | None = None,
    log_format: str = "auto",
) -> ImportLogResult:
    """Import *log* and publish one recoverable version per complete batch.

    See module docstring for crash and replay semantics.  Several common
    argument spellings (``image_path``, ``from_version``, ``name``,
    ``page_size``) are accepted as API aliases.
    """
    base_image = base_image or image_path or base_path
    base_version = base_version or from_version
    image_name = image_name or name or "image.bin"
    block_size = block_size or page_size or DEFAULT_BLOCK_SIZE
    if block_size <= 0:
        raise UsageError("--block-size must be positive")
    os.makedirs(repo.imports_root, exist_ok=True)

    wl, cached_data, session, import_id, jdir, source_dir = _resolve_log(
        repo, log, log_bytes, import_id, log_format
    )
    log_digest = wl.digest

    session = dict(session or {})
    session.update(
        {
            "format": "snapvault-import-session",
            "import_id": import_id,
            "log_sha256": log_digest,
            "log_format": wl.format,
            "log_path": os.path.abspath(os.fspath(log)) if log is not None and not isinstance(log, bytes) else session.get("log_path"),
            "source_dir": source_dir,
            "image_name": image_name,
            "block_size": block_size,
            "base_image_path": os.path.abspath(base_image) if base_image else session.get("base_image_path"),
            "updated_at": now_iso(),
        }
    )
    session.setdefault("batches", [])
    save_session(repo, session)

    # Resolve the starting image state from an existing published baseline,
    # an explicit base version, or the supplied raw image.
    state: ImageState | None = None
    baseline: VersionMeta | None = None
    baseline_vid = base_version_id(import_id)

    recorded_baseline = session.get("baseline_version")
    if recorded_baseline:
        try:
            baseline = repo.get_version(str(recorded_baseline))
            state = state_from_version(baseline, image_name)
        except NotFoundError:
            baseline = None
            state = None

    if base_version:
        anchor = repo.resolve(base_version)
        state = state_from_version(anchor, image_name)
        baseline = anchor
        session["baseline_version"] = anchor.id
        save_session(repo, session)
    elif state is None and base_image:
        if os.path.isfile(base_image):
            try:
                existing_base = repo.get_version(baseline_vid)
            except NotFoundError:
                existing_base = None
            if existing_base is not None:
                baseline = existing_base
                state = state_from_version(baseline, image_name)
            else:
                baseline, state = publish_base_image(
                    repo,
                    base_image,
                    image_name,
                    block_size,
                    baseline_vid,
                    message="starting image for write-log import",
                )
                session["baseline_version"] = baseline.id
                session["base_sha256"] = state.sha256
                session["image_size"] = state.size
                save_session(repo, session)
    elif state is None and base_image and not os.path.isfile(base_image):
        raise NotFoundError(
            f"base image not found: {base_image}; the import journal has no published baseline"
        )
    elif state is None and not base_version and not recorded_baseline:
        # A replay of an already-complete log can recover its state from the
        # first published batch map.  A genuinely first import still needs a
        # starting image; the loop below reports that if no batch exists.
        pass

    if state is not None:
        # CLI/default image name may differ from the recorded baseline's path;
        # prefer the name requested for newly published batch entries while
        # keeping the underlying block map.
        state.path = image_name or state.path
        state.block_size = state.block_size or block_size
        session["image_name"] = state.path
        session["image_size"] = state.size
        session["block_size"] = state.block_size
    else:
        session["image_name"] = image_name
        session["block_size"] = block_size
    save_session(repo, session)

    if not wl.batches:
        raise VaultError("write log contains no complete batches")

    versions: list[VersionMeta] = []
    skipped: list[str] = []
    total_new_blocks = 0
    recorded_by_seq = {int(b.get("sequence", -1)): b for b in session["batches"] if isinstance(b, dict)}

    for batch in wl.batches:
        vid = batch_version_id(import_id, batch.sequence)
        existing: VersionMeta | None = None
        try:
            existing = repo.get_version(vid)
        except NotFoundError:
            existing = None

        if existing is not None:
            state = state_from_version(existing, state.path if state is not None else image_name)
            versions.append(existing)
            skipped.append(vid)
            recorded_by_seq[batch.sequence] = {
                "sequence": batch.sequence,
                "batch_id": batch.batch_id,
                "version": vid,
                "status": "committed",
                "replayed": True,
                "updated_at": now_iso(),
            }
            session["batches"] = [recorded_by_seq[k] for k in sorted(recorded_by_seq)]
            save_session(repo, session)
            continue

        if state is None:
            raise UsageError(
                "cannot process a new batch without a starting image: supply --base-image, "
                "--base-version, or a complete import journal"
            )

        test_pause("import-batch", batch.sequence)
        staging = Staging(repo.tmp_root, vid, current_proc_start())
        try:
            new_state, staged, new_count = apply_batch_writes(repo, state, batch, staging)
            test_pause("import-batch-precommit", batch.sequence)
            image_sha = hash_image_state(repo, new_state)
            version = _commit_batch(
                repo,
                batch,
                import_id,
                log_digest,
                new_state,
                image_sha,
                staged,
            )
            state = new_state
            state.sha256 = image_sha
            total_new_blocks += new_count
        finally:
            staging.cleanup()

        versions.append(version)
        recorded_by_seq[batch.sequence] = {
            "sequence": batch.sequence,
            "batch_id": batch.batch_id,
            "version": vid,
            "status": "committed",
            "log_sha256": log_digest,
            "new_blocks": new_count,
            "committed_at": version.commit.get("committed_at"),
            "updated_at": now_iso(),
        }
        session["batches"] = [recorded_by_seq[k] for k in sorted(recorded_by_seq)]
        save_session(repo, session)

    session["status"] = "complete"
    session["completed_at"] = now_iso()
    session["batch_count"] = len(wl.batches)
    session["version_ids"] = [v.id for v in versions]
    save_session(repo, session)

    return ImportLogResult(
        import_id=import_id,
        log_sha256=log_digest,
        log_format=wl.format,
        batch_count=len(wl.batches),
        baseline=baseline,
        versions=versions,
        skipped=skipped,
        image_name=state.path,
        image_size=state.size,
        block_size=state.block_size,
        block_count=len(state.blocks),
        new_block_count=total_new_blocks,
        journal_dir=jdir,
    )


def import_base_image(
    repo: Repository,
    image_path: str,
    image_name: str = "image.bin",
    block_size: int = DEFAULT_BLOCK_SIZE,
    version_id: str | None = None,
) -> tuple[VersionMeta, ImageState]:
    """Publish a raw image as one block-delta-ready version."""
    vid = version_id or ("img-" + _sha256_bytes(os.urandom(16))[:24])
    return publish_base_image(repo, image_path, image_name, block_size, vid)


# Common API alias for callers that prefer the module/function name
# ``import_log``.
import_log = import_write_log
