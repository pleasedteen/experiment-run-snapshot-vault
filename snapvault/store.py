"""Repository layout, version discovery, index rebuild and garbage collection."""
from __future__ import annotations

import os
import time
from dataclasses import dataclass

from .objects import (
    COMMIT_NAME,
    OBJECTS_DIR,
    REFS_NAME,
    BlobStore,
    load_manifest,
    read_json_file,
)
from .packs import PACKS_DIR, PackStore
from .util import (
    CorruptObject,
    FileLock,
    NotFoundError,
    fsync_dir,
    is_regular_file,
    new_id,
    now_iso,
    pid_alive,
    pretty_json,
    rmtree_quiet,
    test_pause,
    unlink_quiet,
    write_atomic,
)

FORMAT_FILE = "VERSION"
KEY_FILE = "key"
INDEX_FILE = "index.json"
VERSIONS_DIR = "versions"
TMP_DIR = "tmp"
LOCKS_DIR = "locks"
TOMBSTONE_DIR = "tombstones"
TRASH_PREFIX = ".trash-"


def current_proc_start() -> int | None:
    try:
        with open(f"/proc/{os.getpid()}/stat", "rb") as fh:
            fields = fh.read().rsplit(b")", 1)[1].split()
        return int(fields[19])
    except Exception:
        return None


def proc_start(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            fields = fh.read().rsplit(b")", 1)[1].split()
        return int(fields[19])
    except Exception:
        return None


@dataclass
class VersionMeta:
    id: str
    dir: str
    commit: dict
    problem: str | None = None

    @property
    def committed_at_ns(self) -> int:
        return int(self.commit.get("committed_at", 0))

    @property
    def manifest_sha(self) -> str:
        return self.commit.get("manifest_sha256", "")

    @property
    def created_at(self) -> str:
        return self.commit.get("created_at", "")

    @property
    def message(self) -> str:
        return self.commit.get("message", "")


class Repository:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.versions_root = os.path.join(self.root, VERSIONS_DIR)
        self.tmp_root = os.path.join(self.root, TMP_DIR)
        self.locks_root = os.path.join(self.root, LOCKS_DIR)
        self.tombstone_root = os.path.join(self.root, TOMBSTONE_DIR)
        self.blobs = BlobStore(os.path.join(self.root, "objects"))
        self.packs = PackStore(os.path.join(self.root, PACKS_DIR))
        self.index_path = os.path.join(self.root, INDEX_FILE)
        self._locked_index: dict | None = None

    # -- creation / opening ------------------------------------------------
    @classmethod
    def init(cls, root: str) -> "Repository":
        repo = cls(root)
        os.makedirs(repo.versions_root, exist_ok=True)
        os.makedirs(repo.tmp_root, exist_ok=True)
        os.makedirs(repo.locks_root, exist_ok=True)
        os.makedirs(repo.tombstone_root, exist_ok=True)
        os.makedirs(repo.blobs.root, exist_ok=True)
        fmt = os.path.join(repo.root, FORMAT_FILE)
        if not os.path.exists(fmt):
            write_atomic(
                fmt,
                pretty_json(
                    {
                        "format": 1,
                        "kind": "snapvault",
                        "created_at": now_iso(),
                        "repo_key": repo.repo_key(create=True),
                    }
                ),
            )
        if not os.path.exists(repo.index_path):
            repo.rebuild_index()
        return repo

    @classmethod
    def open(cls, root: str) -> "Repository":
        repo = cls(root)
        if not is_regular_file(os.path.join(repo.root, FORMAT_FILE)):
            raise NotFoundError(f"not a snapvault repository: {repo.root}")
        return repo

    def repo_key(self, create: bool = False) -> str:
        path = os.path.join(self.root, KEY_FILE)
        try:
            with open(path, "r", encoding="ascii") as fh:
                return fh.read().strip()
        except FileNotFoundError:
            if not create:
                return ""
            key = os.urandom(16).hex()
            write_atomic(path, (key + "\n").encode("ascii"))
            return key

    # -- locks -------------------------------------------------------------
    def lock(self, name: str = "repo", shared: bool = False) -> FileLock:
        return FileLock(os.path.join(self.locks_root, name + ".lock"), shared=shared)

    # -- version discovery -------------------------------------------------
    def _iter_version_dirs(self):
        try:
            names = sorted(os.listdir(self.versions_root))
        except FileNotFoundError:
            return
        for name in names:
            if name.startswith("."):
                continue
            vdir = os.path.join(self.versions_root, name)
            if not os.path.isdir(vdir):
                continue
            commit_path = os.path.join(vdir, COMMIT_NAME)
            if not is_regular_file(commit_path):
                continue
            try:
                commit = read_json_file(commit_path)
            except (OSError, ValueError):
                continue
            if commit.get("deleted"):
                continue
            if commit.get("id") != name or not commit.get("manifest_sha256"):
                continue
            yield vdir, commit

    def committed_versions(self) -> list[VersionMeta]:
        deleted = set(self._read_tombstones_ids())
        out = []
        for vdir, commit in self._iter_version_dirs():
            if commit["id"] in deleted:
                continue
            out.append(VersionMeta(id=commit["id"], dir=vdir, commit=commit))
        out.sort(key=lambda v: (v.committed_at_ns, v.id))
        return out

    def _read_tombstones_ids(self) -> list[str]:
        try:
            names = os.listdir(self.tombstone_root)
        except FileNotFoundError:
            return []
        return [n[:-5] for n in names if n.endswith(".json")]

    def get_version(self, vid: str) -> VersionMeta:
        if "/" in vid or vid.startswith("."):
            raise NotFoundError(f"invalid version id: {vid!r}")
        for v in self.committed_versions():
            if v.id == vid:
                return v
        raise NotFoundError(f"no such version: {vid}")

    def current(self) -> VersionMeta | None:
        versions = self.committed_versions()
        return versions[-1] if versions else None

    def resolve(self, ref: str | None) -> VersionMeta:
        if ref is None or ref in ("", "current", "latest", "HEAD"):
            v = self.current()
            if v is None:
                raise NotFoundError("repository has no versions yet")
            return v
        return self.get_version(ref)

    # -- reference computation --------------------------------------------
    def _expected_refs(self, version: VersionMeta) -> dict[str, set[str]] | None:
        """sha -> set(paths) from the version manifest, or None if unreadable."""
        try:
            entries = load_manifest(version.dir, version.manifest_sha)
        except Exception:
            return None
        out: dict[str, set[str]] = {}
        for e in entries:
            out.setdefault(e.sha256, set()).add(e.path)
        return out

    def _disk_refs(self, version: VersionMeta) -> dict[str, set[str]] | None:
        """sha -> paths from the stored secondary reference index.

        Understands both layouts: the compact single-file refs.json and the
        legacy per-blob objects/<aa>/<sha>.ref tree.  Returns None when neither
        is usable.
        """
        compact = os.path.join(version.dir, REFS_NAME)
        try:
            doc = read_json_file(compact)
            if isinstance(doc, dict) and doc.get("kind") == "snapvault-version-refs":
                if doc.get("manifest_sha256") not in ("", version.manifest_sha):
                    return None
                out: dict[str, set[str]] = {}
                for ref in doc.get("refs", {}).values():
                    sha = ref.get("sha256")
                    if isinstance(sha, str) and len(sha) == 64:
                        out.setdefault(sha, set()).update(ref.get("paths", []))
                if out:
                    return out
        except (OSError, ValueError):
            pass
        objects_dir = os.path.join(version.dir, OBJECTS_DIR)
        if not os.path.isdir(objects_dir):
            return None
        legacy: dict[str, set[str]] = {}
        found = 0
        for fan in os.listdir(objects_dir):
            fan_dir = os.path.join(objects_dir, fan)
            if len(fan) != 2 or not os.path.isdir(fan_dir):
                continue
            for name in os.listdir(fan_dir):
                if not name.endswith(".ref"):
                    continue
                try:
                    ref_doc = read_json_file(os.path.join(fan_dir, name))
                except (OSError, ValueError):
                    continue
                sha = ref_doc.get("sha256")
                if isinstance(sha, str) and len(sha) == 64:
                    legacy.setdefault(sha, set()).update(ref_doc.get("paths", []))
                    found += 1
        return legacy if found else None

    # -- unified content access (loose blobs and pack carriers) -----------
    def content_exists(self, sha: str) -> bool:
        return self.blobs.exists(sha) or self.packs.contains(sha)

    def locate_content(self, sha: str):
        """Return ('loose', path) or ('pack', (pack_id, entry)) or None."""
        if self.blobs.exists(sha):
            return "loose", self.blobs.path(sha)
        found = self.packs.find(sha)
        if found is not None:
            return "pack", found
        return None

    def verify_content(self, sha: str, size: int | None = None) -> None:
        """Verify one blob wherever it lives, reading only its own bytes."""
        from .restore import verify_blob

        loose = self.blobs.path(sha)
        if os.path.isfile(loose):
            verify_blob(self, sha, size)
            return
        found = self.packs.find(sha)
        if found is None:
            raise CorruptObject(sha, "missing object")
        pack_id, entry = found
        if size is not None and entry["size"] != size:
            raise CorruptObject(sha, f"size mismatch ({entry['size']} != {size})")
        self.packs.span_verify(pack_id, entry)

    def stored_content(self) -> dict[str, int]:
        """sha -> size for every physically stored blob (loose and packed)."""
        out = self.packs.all_shas()
        for sha, _path, size in self.blobs.iter_entries():
            out.setdefault(sha, size)
        return out

    def reference_map(self) -> tuple[dict[str, set[str]], list[str]]:
        """All live blob references across committed versions.

        Manifests are authoritative (they are covered by the commit digest).
        Stored ref files are only a fallback, so a lost index cannot cause data
        loss.  Returns (refs, warnings).
        """
        refs: dict[str, set[str]] = {}
        problems: list[str] = []
        for version in self.committed_versions():
            expected = self._expected_refs(version)
            disk = self._disk_refs(version)
            if expected is None:
                if disk is None:
                    problems.append(
                        f"version {version.id}: both manifest and reference index unreadable"
                    )
                else:
                    problems.append(
                        f"version {version.id}: manifest unreadable, using stored references"
                    )
                source = disk or {}
            else:
                source = expected
                if disk is not None and disk != expected:
                    problems.append(
                        f"version {version.id}: stored references disagree with manifest"
                    )
            for sha, paths in source.items():
                refs.setdefault(sha, set()).update(paths)
        return refs, problems

    def locate_blob(self, sha: str) -> list[tuple[str, str]]:
        """All (version_id, path) pairs that reference *sha*.

        Uses manifests (authoritative) and falls back to stored refs, so it
        also works when index.json is gone.
        """
        out: list[tuple[str, str]] = []
        for version in self.committed_versions():
            refs = self._expected_refs(version)
            if refs is None:
                refs = self._disk_refs(version) or {}
            for path in sorted(refs.get(sha, ()), key=os.fsencode):
                out.append((version.id, path))
        return out

    # -- index rebuild -----------------------------------------------------
    def _read_tombstones(self) -> list[dict]:
        """Crash-safe deletion records, independent of index.json."""
        out = []
        try:
            names = sorted(os.listdir(self.tombstone_root))
        except FileNotFoundError:
            return out
        for name in names:
            if not name.endswith(".json"):
                continue
            try:
                rec = read_json_file(os.path.join(self.tombstone_root, name))
            except (OSError, ValueError):
                continue
            if isinstance(rec, dict) and isinstance(rec.get("id"), str):
                out.append(rec)
        return out

    def _write_tombstone(self, vid: str, reason: str) -> None:
        os.makedirs(self.tombstone_root, exist_ok=True)
        write_atomic(
            os.path.join(self.tombstone_root, vid + ".json"),
            pretty_json({"id": vid, "deleted_at": now_iso(), "reason": reason}),
        )

    def write_tombstone(self, vid: str, reason: str) -> None:
        self._write_tombstone(vid, reason)

    def tombstone_for(self, vid: str) -> dict | None:
        try:
            rec = read_json_file(os.path.join(self.tombstone_root, vid + ".json"))
        except (OSError, ValueError):
            return None
        return rec if isinstance(rec, dict) else None

    def _raw_user_tombstones(self) -> dict[str, dict]:
        """Tombstone ids from index.json only (used to detect rollback)."""
        out: dict[str, dict] = {}
        try:
            old = read_json_file(self.index_path)
        except (OSError, ValueError):
            return out
        for rec in old.get("deleted", []):
            if isinstance(rec, dict) and isinstance(rec.get("id"), str):
                out[rec["id"]] = rec
        return out

    def _build_index(self, generation: int) -> tuple[dict, dict]:
        versions = self.committed_versions()
        refs_by_version: dict[str, dict] = {}
        for v in versions:
            expected = self._expected_refs(v)
            if expected is None:
                expected = self._disk_refs(v) or {}
            refs_by_version[v.id] = {
                sha: sorted(paths, key=os.fsencode) for sha, paths in sorted(expected.items())
            }
        # A deleted version stays deleted: tombstones live outside index.json,
        # and any tombstone the index used to know about but no longer lists is
        # treated as a rolled-back record and re-applied.
        deleted_map: dict[str, dict] = {}
        for rec in self._read_tombstones():
            deleted_map[rec["id"]] = rec
        for rec in self._raw_user_tombstones().values():
            deleted_map.setdefault(rec["id"], rec)
        live_ids = {v.id for v in versions}
        deleted = [deleted_map[i] for i in sorted(deleted_map) if i not in live_ids]
        index = {
            "format": 1,
            "kind": "snapvault-index",
            "repo_key": self.repo_key(),
            "rebuildable": True,
            "derived_from": [
                "versions/*/commit.json",
                "versions/*/manifest.json (sha256 checked against commit)",
                "versions/*/refs.json or legacy objects/**/*.ref",
                "packs/**/*.idx (rebuildable from the carrier itself)",
            ],
            "generation": generation,
            "updated_at": now_iso(),
            "head": versions[-1].id if versions else None,
            "versions": [
                {
                    "id": v.id,
                    "created_at": v.created_at,
                    "committed_at": v.committed_at_ns,
                    "message": v.message,
                    "source": v.commit.get("source", ""),
                    "manifest_sha256": v.manifest_sha,
                    "file_count": v.commit.get("file_count", 0),
                    "total_bytes": v.commit.get("total_bytes", 0),
                    "blob_count": v.commit.get("blob_count", 0),
                }
                for v in versions
            ],
            "deleted": deleted,
            "refs": refs_by_version,
        }
        return index, refs_by_version

    def rebuild_index(self, force: bool = True, locked: bool = False) -> tuple[dict, bool]:
        """Recompute index.json from on-disk metadata.  Returns (index, changed)."""
        if not locked:
            with self.lock():
                return self.rebuild_index(force=force, locked=True)
        old_gen = 0
        try:
            old = read_json_file(self.index_path)
            old_gen = int(old.get("generation", 0))
        except (OSError, ValueError):
            old = None
        index, _ = self._build_index(old_gen + 1)
        changed = True
        if old is not None and not force:
            changed = _index_equivalent(old, index)
        if changed:
            write_atomic(self.index_path, pretty_json(index))
        else:
            index["generation"] = old_gen
        return index, changed

    def load_index(self) -> tuple[dict, bool]:
        """Read index.json; transparently rebuild if missing/corrupt/stale.

        Returns (index, was_rebuilt).
        """
        try:
            index = read_json_file(self.index_path)
            if not isinstance(index, dict) or index.get("kind") != "snapvault-index":
                raise ValueError("wrong index kind")
            computed, _ = self._build_index(int(index.get("generation", 0)))
            if _index_equivalent(index, computed, strict_stale=True):
                return index, False
        except (OSError, ValueError):
            pass
        index, _ = self.rebuild_index(force=True)
        return index, True

    def index_state(self) -> tuple[str, dict]:
        """Classify index.json: 'ok', 'missing', 'corrupt', 'stale' or 'rolled_back'.

        rolled_back means the file is well formed but describes fewer versions
        than are committed on disk (e.g. an old copy was put back).
        """
        try:
            index = read_json_file(self.index_path)
            if not isinstance(index, dict) or index.get("kind") != "snapvault-index":
                return "corrupt", {}
        except FileNotFoundError:
            return "missing", {}
        except (OSError, ValueError):
            return "corrupt", {}
        computed, _ = self._build_index(int(index.get("generation", 0)))
        if _index_equivalent(index, computed, strict_stale=True):
            return "ok", index
        old_ids = {v.get("id") for v in index.get("versions", [])}
        new_ids = {v.get("id") for v in computed.get("versions", [])}
        if not new_ids <= old_ids:
            return "rolled_back", index
        return "stale", index

    def update_index_after_commit(self, new_version: VersionMeta, refs: dict[str, set[str]]) -> None:
        """Called with the repo lock held, after commit.json exists.

        The index is always rewritten from the authoritative per-version
        metadata (commit.json exists at this point, so the new version is
        included).  Starting from scratch means a stale or rolled-back
        index.json can never narrow the live set.
        """
        self._write_index_from_disk()

    def update_index_after_delete(self, vid: str, reason: str) -> None:
        """Called with the repo lock held, after the version dir is gone."""
        self._write_index_from_disk()

    def _write_index_from_disk(self) -> dict:
        try:
            old = read_json_file(self.index_path)
            gen = int(old.get("generation", 0)) + 1
        except (OSError, ValueError):
            gen = 1
        index, _ = self._build_index(gen)
        write_atomic(self.index_path, pretty_json(index))
        return index

    # -- garbage collection ------------------------------------------------
    def gc(self, dry_run: bool = False, force: bool = False) -> dict:
        """Delete blobs with no live reference, dead staging and trash dirs.

        If any version's reference information is completely unreadable we
        refuse to delete blobs (a read error must never turn into data loss);
        pass force=True to override.
        """
        with self.lock():
            refs, problems = self.reference_map()
            pinned, pins_ignored = self._live_pins(live_only=True)
            live = set(refs) | pinned
            # A full structural scan before any destructive step: a damaged
            # carrier must never be deleted or compacted around silently.
            pack_problems = self.packs.check_packs()
            stored = self.stored_content()
            loose = list(self.blobs.iter_entries())
            loose_orphans = [
                (sha, path, size) for sha, path, size in loose if sha not in live
            ]
            pack_plan = self._pack_gc_plan(live)
            # A damaged carrier cannot be trusted: never delete or rewrite
            # around it unless the caller explicitly forces the issue.
            unsafe_pack = bool(pack_problems)
            unsafe_refs = any(
                "both manifest and reference index unreadable" in p for p in problems
            )
            if (unsafe_refs or unsafe_pack) and not force:
                detail = list(problems)
                if unsafe_pack:
                    detail.extend(
                        f"{p} (a damaged pack blocks collection; use --force to override)"
                        for p in pack_problems
                    )
                    detail.append(
                        "refusing to collect: a pack carrier is damaged; "
                        "run with --force to override"
                    )
                else:
                    detail.append(
                        "refusing to collect: a version's references are unreadable; "
                        "run with --force to override"
                    )
                return self._empty_gc_stats(
                    refs, pinned, loose, pack_plan, pins_ignored, detail, dry_run, True
                )
            orphan_blob_count = len(loose_orphans) + pack_plan["dead_record_count"]
            orphan_bytes = (
                sum(size for _, _, size in loose_orphans) + pack_plan["dead_record_bytes"]
            )
            test_pause("gc-orphans", orphan_blob_count)
            if dry_run:
                return {
                    "live_blobs": len(refs),
                    "pinned_blobs": len(pinned),
                    "total_blobs": len(stored),
                    "stored_packs": pack_plan["total_packs"],
                    "orphan_blobs": orphan_blob_count,
                    "orphan_bytes": orphan_bytes,
                    "packs_removed": len(pack_plan["dead_packs"]),
                    "packs_compacted": len(pack_plan["mixed_packs"]),
                    "staging_dirs_removed": 0,
                    "staging_bytes_freed": 0,
                    "incomplete_versions_removed": 0,
                    "abandoned_pins_ignored": pins_ignored,
                    "problems": list(problems) + list(self.packs.problems),
                    "dry_run": dry_run,
                    "aborted": False,
                }
            # Loose objects with no live reference.
            for sha, path, _size in loose_orphans:
                unlink_quiet(path)
            self.blobs.prune_empty_dirs()
            # Carriers: dead packs deleted, mixed ones compacted to only the
            # records that still have a reference.
            test_pause("gc-compact", len(pack_plan["mixed_packs"]))
            for pack_id in pack_plan["dead_packs"]:
                self.packs.delete_pack(pack_id)
            for pack_id, keep_shas in pack_plan["mixed_packs"]:
                self._compact_pack(pack_id, keep_shas)
            self.packs.prune_empty_dirs()
            self.packs.sweep_tmp()
            self.packs.sweep_orphan_indexes()
            freed_staging, swept_dirs = self._sweep_tmp()
            self._sweep_trash()
            self._sweep_tombstoned_versions()
            swept_incomplete = self._sweep_incomplete_versions()
            self.rebuild_index(force=False, locked=True)
            return {
                "live_blobs": len(refs),
                "pinned_blobs": len(pinned),
                "total_blobs": len(stored),
                "stored_packs": pack_plan["total_packs"],
                "orphan_blobs": orphan_blob_count,
                "orphan_bytes": orphan_bytes,
                "packs_removed": len(pack_plan["dead_packs"]),
                "packs_compacted": len(pack_plan["mixed_packs"]),
                "staging_dirs_removed": swept_dirs,
                "staging_bytes_freed": freed_staging,
                "incomplete_versions_removed": swept_incomplete,
                "abandoned_pins_ignored": pins_ignored,
                "problems": list(problems) + list(self.packs.problems),
                "dry_run": dry_run,
                "aborted": False,
            }

    def _empty_gc_stats(
        self, refs, pinned, loose, pack_plan, pins_ignored, problems, dry_run, aborted
    ) -> dict:
        return {
            "live_blobs": len(refs),
            "pinned_blobs": len(pinned),
            "total_blobs": len(loose) + pack_plan["total_records"],
            "stored_packs": pack_plan["total_packs"],
            "orphan_blobs": 0,
            "orphan_bytes": 0,
            "packs_removed": 0,
            "packs_compacted": 0,
            "staging_dirs_removed": 0,
            "staging_bytes_freed": 0,
            "incomplete_versions_removed": 0,
            "abandoned_pins_ignored": pins_ignored,
            "problems": problems,
            "dry_run": dry_run,
            "aborted": aborted,
        }

    def _pack_gc_plan(self, live: set[str]) -> dict:
        """Classify every carrier as dead, fully-live, or mixed.

        Mixed carriers carry both referenced and orphaned records and are
        rewritten with only the live ones.  Re-running gc after a crash simply
        re-classifies the carriers left on disk, so the work always converges.
        """
        dead_packs: list[str] = []
        mixed_packs: list[tuple[str, list[str]]] = []
        dead_record_count = 0
        dead_record_bytes = 0
        total_packs = 0
        total_records = 0
        for pack_id, _path, doc in self.packs.iter_packs():
            total_packs += 1
            entries = doc["entries"]
            total_records += len(entries)
            keep = [e for e in entries if e["sha256"] in live]
            if not keep:
                dead_packs.append(pack_id)
                dead_record_count += len(entries)
                dead_record_bytes += sum(e["size"] for e in entries)
            elif len(keep) == len(entries):
                continue  # fully live: leave the carrier untouched
            else:
                mixed_packs.append((pack_id, [e["sha256"] for e in keep]))
                dead_record_count += len(entries) - len(keep)
                dead_record_bytes += sum(
                    e["size"] for e in entries if e["sha256"] not in live
                )
        return {
            "dead_packs": sorted(dead_packs),
            "mixed_packs": mixed_packs,
            "dead_record_count": dead_record_count,
            "dead_record_bytes": dead_record_bytes,
            "total_packs": total_packs,
            "total_records": total_records,
        }

    def _compact_pack(self, pack_id: str, keep_shas: list[str]) -> None:
        """Rewrite one carrier keeping only *keep_shas*.

        The replacement is fully written and indexed before the old carrier
        is unlinked, so a crash either keeps the old carrier or leaves both
        (the duplicate is harmless and converges on the next gc).
        """
        from .packs import HEADER_SIZE

        pack_path = self.packs.pack_path(pack_id)
        doc = self.packs._load().get(pack_id)
        if doc is None:
            return
        by_sha = {e["sha256"]: e for e in doc["entries"]}
        tmp_dir = os.path.join(self.tmp_root, f"compact-{new_id()}")
        os.makedirs(tmp_dir, exist_ok=True)
        try:
            records: list[tuple[str, str]] = []
            with open(pack_path, "rb") as fh:
                for sha in keep_shas:
                    entry = by_sha.get(sha)
                    if entry is None:
                        continue
                    part = os.path.join(tmp_dir, sha)
                    fh.seek(entry["offset"] + HEADER_SIZE)
                    remaining = entry["size"]
                    with open(part, "wb") as out:
                        while remaining > 0:
                            chunk = fh.read(min(1024 * 1024, remaining))
                            if not chunk:
                                raise CorruptObject(sha, "truncated while compacting pack")
                            out.write(chunk)
                            remaining -= len(chunk)
                    records.append((sha, part))
            if records:
                self.packs.write_pack(records)
        finally:
            rmtree_quiet(tmp_dir)
        self.packs.delete_pack(pack_id)

    def _live_pins(self, live_only: bool) -> tuple[set[str], int]:
        """Blobs pinned by a backup whose process is still alive.

        A pin is trusted only while its owner process runs; a pin left behind
        by a killed backup can never protect a blob, so "reclaim blobs whose
        only referent is a dead backup" holds.
        """
        pinned: set[str] = set()
        ignored = 0
        try:
            names = os.listdir(self.tmp_root)
        except FileNotFoundError:
            return pinned, 0
        for name in names:
            path = os.path.join(self.tmp_root, name)
            if not os.path.isdir(path) or not name.startswith("backup-"):
                continue
            owner_path = os.path.join(path, "owner.json")
            try:
                owner = read_json_file(owner_path)
                pid = int(owner.get("pid", -1))
                alive = pid_alive(pid)
                if alive and owner.get("started") is not None:
                    alive = proc_start(pid) == owner.get("started")
            except (OSError, ValueError):
                alive = False
            pin_dir = os.path.join(path, "pin")
            try:
                pins = os.listdir(pin_dir)
            except OSError:
                pins = []
            if alive:
                pinned.update(p for p in pins if len(p) == 64)
            else:
                ignored += len(pins)
        return pinned, ignored

    def _sweep_tmp(self) -> tuple[int, int]:
        freed = 0
        count = 0
        try:
            names = os.listdir(self.tmp_root)
        except FileNotFoundError:
            return 0, 0
        now = time.time()
        for name in names:
            path = os.path.join(self.tmp_root, name)
            if not os.path.isdir(path) or name.startswith("."):
                continue
            owner_path = os.path.join(path, "owner.json")
            alive = False
            try:
                owner = read_json_file(owner_path)
                pid = int(owner.get("pid", -1))
                started = owner.get("started")
                alive = pid_alive(pid)
                if alive and started is not None:
                    alive = proc_start(pid) == started
            except (OSError, ValueError):
                try:
                    alive = now - os.stat(path).st_mtime < 3600
                except OSError:
                    continue
            if alive:
                continue
            try:
                st = os.stat(path)
            except OSError:
                continue
            for base, _dirs, files in os.walk(path):
                for f in files:
                    try:
                        freed += os.lstat(os.path.join(base, f)).st_size
                    except OSError:
                        pass
            rmtree_quiet(path)
            count += 1
        return freed, count

    def _sweep_tombstoned_versions(self) -> int:
        """Finish deletions whose process died between tombstone and rename."""
        removed = 0
        for vid in self._read_tombstones_ids():
            vdir = os.path.join(self.versions_root, vid)
            if os.path.isdir(vdir) and not os.path.islink(vdir):
                trash = os.path.join(
                    self.versions_root, f".trash-{vid}.{new_id()[:6]}"
                )
                try:
                    os.rename(vdir, trash)
                except OSError:
                    continue
                fsync_dir(self.versions_root)
                rmtree_quiet(trash)
                removed += 1
        return removed

    def _sweep_incomplete_versions(self) -> int:
        """Remove version dirs whose commit.json was never published.

        Version directories are only ever created while holding the exclusive
        repository lock, and commit.json is written before that lock is
        released.  gc also runs under that lock, so any version dir without a
        commit.json belongs to a backup that died mid-commit and is garbage.
        """
        removed = 0
        try:
            names = os.listdir(self.versions_root)
        except FileNotFoundError:
            return 0
        for name in names:
            if name.startswith(".") or name == "lost+found":
                continue
            vdir = os.path.join(self.versions_root, name)
            if not os.path.isdir(vdir) or os.path.islink(vdir):
                continue
            if os.path.exists(os.path.join(vdir, COMMIT_NAME)):
                continue
            rmtree_quiet(vdir)
            removed += 1
        return removed

    def _sweep_trash(self) -> None:
        try:
            names = os.listdir(self.versions_root)
        except FileNotFoundError:
            return
        for name in names:
            if name.startswith(TRASH_PREFIX):
                rmtree_quiet(os.path.join(self.versions_root, name))


def _index_equivalent(old: dict, new: dict, strict_stale: bool = False) -> bool:
    def strip(d):
        d = dict(d)
        for k in ("generation", "updated_at", "derived_from"):
            d.pop(k, None)
        return d

    a, b = strip(old), strip(new)
    if strict_stale:
        # detect a rolled-back/missing version entry
        old_ids = [v.get("id") for v in a.get("versions", [])]
        new_ids = [v.get("id") for v in b.get("versions", [])]
        if old_ids != new_ids:
            return False
        if a.get("refs") != b.get("refs"):
            return False
        if a.get("head") != b.get("head"):
            return False
    return a == b
