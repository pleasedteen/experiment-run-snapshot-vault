"""Compact version-metadata deltas.

The first self-contained manifest in a lineage remains the complete base
底本.  Later backups normally store only the entries that differ from the
immediately preceding projected version.  A delta is pinned by the commit's
``manifest_sha256`` and can be replayed from its parent, so reopening a
repository only needs the base metadata, the retained delta records, and the
content-addressed blobs.

Deltas are deliberately ordinary JSON documents named ``manifest.json``:
``objects.load_manifest`` detects them and reconstructs the full entry list
used by restore, show, verify, index rebuild and GC.
"""
from __future__ import annotations

import os
from typing import Iterable

from .objects import Entry
from .util import CorruptObject, canonical_json

DELTA_KIND = "snapvault-delta-manifest"
DELTA_FORMAT = 2


def entry_from_json(doc: dict) -> Entry:
    try:
        return Entry(
            path=str(doc["path"]),
            sha256=str(doc["sha256"]),
            size=int(doc["size"]),
            mode=int(doc.get("mode", 0o644)),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise CorruptObject("delta", f"invalid file entry: {exc}") from exc


def is_delta_doc(doc: object) -> bool:
    return (
        isinstance(doc, dict)
        and (
            doc.get("kind") == DELTA_KIND
            or (doc.get("format") == DELTA_FORMAT and isinstance(doc.get("changes"), dict))
        )
    )


def diff_entries(
    parent: Iterable[Entry], current: Iterable[Entry]
) -> tuple[list[Entry], list[str]]:
    """Return (upserted/current entries, removed paths) from *parent* to *current*."""
    parent_map = {e.path: e for e in parent}
    current_list = list(current)
    current_map = {e.path: e for e in current_list}

    upserts = [
        current_map[path]
        for path in sorted(current_map, key=os.fsencode)
        if parent_map.get(path) != current_map[path]
    ]
    deletes = sorted(
        set(parent_map) - set(current_map),
        key=os.fsencode,
    )
    return upserts, deletes


def build_delta_document(
    *,
    version: str,
    source: str,
    message: str,
    created_at: str,
    current_entries: list[Entry],
    parent_version: str,
    parent_manifest_sha: str,
    upserts: list[Entry],
    deletes: list[str],
) -> dict:
    total_bytes = sum(e.size for e in current_entries)
    blob_count = len({e.sha256 for e in current_entries})
    return {
        "format": DELTA_FORMAT,
        "kind": DELTA_KIND,
        "version": version,
        "created_at": created_at,
        "source": source,
        "message": message,
        "file_count": len(current_entries),
        "total_bytes": total_bytes,
        "blob_count": blob_count,
        "parent_version": parent_version,
        "parent_manifest_sha256": parent_manifest_sha,
        "change_count": len(upserts) + len(deletes),
        "changes": {
            "upsert": [e.to_json() for e in sorted(upserts, key=lambda e: os.fsencode(e.path))],
            "delete": sorted(deletes, key=os.fsencode),
        },
    }


def encode_delta(doc: dict) -> bytes:
    return canonical_json(doc)


def apply_delta(doc: dict, parent_entries: list[Entry]) -> list[Entry]:
    """Apply a delta document to a reconstructed parent manifest."""
    changes = doc.get("changes")
    if not isinstance(changes, dict):
        raise CorruptObject(str(doc.get("version", "delta")), "delta has no changes object")

    current = {e.path: e for e in parent_entries}
    for raw_entry in changes.get("upsert", []):
        if not isinstance(raw_entry, dict):
            raise CorruptObject(str(doc.get("version", "delta")), "invalid upsert record")
        entry = entry_from_json(raw_entry)
        current[entry.path] = entry

    for path in changes.get("delete", []):
        if not isinstance(path, str) or not path:
            raise CorruptObject(str(doc.get("version", "delta")), "invalid delete path")
        current.pop(path, None)

    return sorted(current.values(), key=lambda e: os.fsencode(e.path))


def _repository_root(vdir: str) -> str:
    """Find the repository root for a manifest directory in either layout."""
    path = os.path.abspath(vdir)
    while True:
        if os.path.isfile(os.path.join(path, "VERSION")) and os.path.isdir(
            os.path.join(path, "versions")
        ):
            return path
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    # Fallback for the normal <repo>/versions/<id> layout.
    return os.path.dirname(os.path.dirname(os.path.abspath(vdir)))


def version_dir_candidates(vdir: str, version_id: str) -> list[str]:
    """Locate a chain parent in the live tree or the preserved-base area.

    Deleting a version that is still an ancestor of a live delta moves its
    metadata to ``metadata/bases/<id>`` instead of destroying the chain.
    """
    if (
        not isinstance(version_id, str)
        or not version_id
        or "/" in version_id
        or os.sep in version_id
        or version_id in (".", "..")
        or "\x00" in version_id
    ):
        raise CorruptObject(str(version_id), "invalid parent version id")

    repo_root = _repository_root(vdir)
    return [
        os.path.join(repo_root, "versions", version_id),
        os.path.join(repo_root, "metadata", "bases", version_id),
    ]


def find_version_dir(vdir: str, version_id: str) -> str:
    for candidate in version_dir_candidates(vdir, version_id):
        if os.path.isdir(candidate) and os.path.isfile(os.path.join(candidate, "manifest.json")):
            return candidate
    raise CorruptObject(version_id, "parent version metadata is missing")


def resolve_delta(vdir: str, doc: dict, seen: set[str] | None = None) -> list[Entry]:
    """Reconstruct the full entry list for a delta manifest."""
    if seen is None:
        seen = set()
    current_real = os.path.realpath(vdir)
    if current_real in seen:
        raise CorruptObject(str(doc.get("version", "delta")), "delta parent cycle detected")
    seen.add(current_real)

    parent_id = doc.get("parent_version")
    parent_sha = doc.get("parent_manifest_sha256")
    if not isinstance(parent_id, str) or not isinstance(parent_sha, str):
        raise CorruptObject(str(doc.get("version", "delta")), "delta lacks a parent pointer")

    parent_vdir = find_version_dir(vdir, parent_id)
    # Imported lazily to avoid an import cycle with objects.py.
    from .objects import load_manifest

    parent_entries = load_manifest(parent_vdir, parent_sha, _seen=seen)
    return apply_delta(doc, parent_entries)
