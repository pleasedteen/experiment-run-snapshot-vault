"""Command line interface for snapvault.

Exit codes: 0 success, 1 error/verification failure, 2 usage error.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

from . import __version__
from .backup import create_version
from .delete import delete_version
from .restore import restore_file_to, restore_version
from .store import Repository
from .util import (
    CorruptObject,
    NotFoundError,
    UsageError,
    VaultError,
    human_size,
    warn,
)


def _repo(path: str, must_exist: bool = True) -> Repository:
    if must_exist:
        return Repository.open(path)
    if os.path.exists(os.path.join(path, "VERSION")):
        return Repository.open(path)
    return Repository.init(path)


def cmd_init(args) -> int:
    repo = Repository.init(args.repo)
    print(f"initialized snapvault repository at {repo.root}")
    return 0


def cmd_backup(args) -> int:
    repo = _repo(args.repo)
    result = create_version(repo, args.source, args.message or "")
    v = result.version
    if args.json:
        print(
            json.dumps(
                {
                    "version": v.id,
                    "files": result.file_count,
                    "bytes": result.total_bytes,
                    "blobs": result.blob_count,
                    "deduplicated_bytes": result.deduplicated_bytes,
                },
                sort_keys=True,
            )
        )
    else:
        print(f"created version {v.id}")
        print(f"  files:      {result.file_count}")
        print(f"  bytes:      {human_size(result.total_bytes)}")
        print(f"  unique blobs: {result.blob_count}")
        if result.deduplicated_bytes:
            print(f"  deduplicated: {human_size(result.deduplicated_bytes)}")
        print(f"  source:     {v.commit.get('source', '')}")
    return 0


def cmd_list(args) -> int:
    repo = _repo(args.repo)
    state, _ = repo.index_state()
    index, rebuilt = repo.load_index()
    if rebuilt:
        reason = {
            "missing": "index.json was missing",
            "corrupt": "index.json was unreadable",
            "rolled_back": "index.json was older than the committed versions",
            "stale": "index.json disagreed with version metadata",
        }.get(state, "index.json was rebuilt")
        warn(f"{reason}; rebuilt it from version metadata")
    versions = index.get("versions", [])
    head = index.get("head")
    if args.json:
        print(json.dumps(index, indent=2, sort_keys=True))
        return 0
    if not versions:
        print("(no versions)")
        if args.show_deleted:
            for d in index.get("deleted", []):
                print(f" -{d['id']:33} {'deleted':>6} {d.get('deleted_at', ''):19}  {d.get('reason','')}")
        return 0
    print(f"{'VERSION':34} {'FILES':>6} {'SIZE':>10}  CREATED              MESSAGE")
    for v in versions:
        marker = "*" if v["id"] == head else " "
        print(
            f"{marker}{v['id']:33} {v.get('file_count', 0):>6} "
            f"{human_size(int(v.get('total_bytes', 0))):>10}  "
            f"{v.get('created_at', ''):19}  {v.get('message', '')}"
        )
    if args.show_deleted:
        for d in index.get("deleted", []):
            print(f" -{d['id']:33} {'deleted':>6} {d.get('deleted_at', ''):19}  {d.get('reason','')}")
    return 0


def cmd_show(args) -> int:
    repo = _repo(args.repo)
    version = repo.resolve(args.version)
    from .objects import load_manifest

    entries = load_manifest(version.dir, version.manifest_sha)
    if args.json:
        print(
            json.dumps(
                {
                    "id": version.id,
                    "commit": version.commit,
                    "files": [e.to_json() for e in entries],
                },
                indent=2,
                sort_keys=True,
            )
        )
        return 0
    print(f"version {version.id}")
    print(f"  created: {version.created_at}")
    print(f"  source:  {version.commit.get('source','')}")
    if version.message:
        print(f"  message: {version.message}")
    print(f"  files:   {len(entries)}")
    for e in entries:
        print(f"    {human_size(e.size):>10}  {e.sha256[:12]}  {e.path}")
    return 0


def cmd_restore(args) -> int:
    repo = _repo(args.repo)
    version = repo.resolve(args.version)
    try:
        if args.file:
            if args.to:
                dest = args.to
                size = restore_file_to(repo, version, args.file, dest)
                print(f"restored {args.file} from {version.id} -> {dest} ({human_size(size)})")
                return 0
            if not args.target:
                raise UsageError("restoring a single file needs --target DIR or --to FILE")
            written, problems = restore_version(
                repo, version, args.target, only=args.file, overwrite=not args.no_overwrite
            )
        else:
            if not args.target:
                raise UsageError("restore needs --target DIR")
            written, problems = restore_version(
                repo, version, args.target, overwrite=not args.no_overwrite
            )
    except CorruptObject as exc:
        # Single-file restore failed: name every version/path that shares the
        # damaged content, then leave the original destination untouched.
        print(
            f"refusing to restore version {version.id} file {args.file}: "
            f"required content is damaged",
            file=sys.stderr,
        )
        print(f"  version {version.id}  file {args.file}: {exc}", file=sys.stderr)
        for vid, path in repo.locate_blob(exc.blob_id):
            print(f"  also referenced by version {vid}  file {path}", file=sys.stderr)
        print("  destination left unchanged", file=sys.stderr)
        return 1
    if problems:
        print(
            f"refusing to restore version {version.id}: required content is damaged",
            file=sys.stderr,
        )
        for p in problems:
            print(f"  version {version.id}  file {p.path}: {p.kind} object {p.sha}", file=sys.stderr)
        print("  destination left unchanged", file=sys.stderr)
        return 1
    print(f"restored {written} file(s) from {version.id} -> {os.path.abspath(args.target)}")
    return 0


def cmd_delete(args) -> int:
    repo = _repo(args.repo)
    version = delete_version(repo, args.version)
    print(f"deleted version {version.id}")
    return 0


def cmd_gc(args) -> int:
    repo = _repo(args.repo)
    stats = repo.gc(dry_run=args.dry_run, force=args.force)
    for p in stats["problems"]:
        warn(p)
    if args.json:
        print(json.dumps(stats, indent=2, sort_keys=True))
        return 1 if stats.get("aborted") else 0
    verb = "would free" if stats["dry_run"] else "freed"
    print(
        f"gc: {stats['live_blobs']} live, {stats['total_blobs']} total blobs in "
        f"{stats.get('stored_packs', 0)} pack(s); "
        f"{stats['orphan_blobs']} unreferenced ({human_size(stats['orphan_bytes'])}), "
        f"{verb} {human_size(stats['orphan_bytes'])}"
    )
    if stats.get("packs_removed") or stats.get("packs_compacted"):
        print(
            f"gc: removed {stats.get('packs_removed', 0)} dead pack(s), "
            f"compacted {stats.get('packs_compacted', 0)} mixed pack(s)"
        )
    if stats.get("pinned_blobs"):
        print(f"gc: {stats['pinned_blobs']} blob(s) held by running backups were not collected")
    if stats.get("staging_dirs_removed"):
        print(
            f"gc: removed {stats['staging_dirs_removed']} dead staging dir(s), "
            f"{human_size(stats['staging_bytes_freed'])}"
        )
    if stats.get("incomplete_versions_removed"):
        print(f"gc: removed {stats['incomplete_versions_removed']} unfinished version dir(s)")
    return 1 if stats.get("aborted") else 0


def cmd_reindex(args) -> int:
    repo = _repo(args.repo)
    index, _changed = repo.rebuild_index(force=True)
    print(
        f"index rebuilt: {len(index.get('versions', []))} version(s), "
        f"{len(index.get('deleted', []))} tombstone(s), head={index.get('head')}"
    )
    return 0


def cmd_info(args) -> int:
    repo = _repo(args.repo)
    state, _ = repo.index_state()
    try:
        index = repo.load_index()[0]
    except VaultError:
        index = {}
    versions = repo.committed_versions()
    refs, problems = repo.reference_map()
    loose = list(repo.blobs.iter_entries())
    packed = repo.packs.all_shas()
    stored = repo.stored_content()
    pack_count = sum(1 for _ in repo.packs.iter_packs())
    live = set(refs)
    orphan_bytes = sum(size for sha, size in stored.items() if sha not in live)
    pack_bytes = 0
    for _pid, path, _doc in repo.packs.iter_packs():
        try:
            pack_bytes += os.path.getsize(path)
        except OSError:
            pass
    doc = {
        "repo": repo.root,
        "index_state": state,
        "index_rebuildable": True,
        "index_rebuild_sources": [
            "versions/<id>/commit.json",
            "versions/<id>/manifest.json (sha256 pinned by commit.json)",
            "versions/<id>/refs.json (or legacy objects/<aa>/<sha256>.ref)",
            "packs/<aa>/<id>.idx (rebuildable from the carrier itself)",
            "tombstones/<id>.json",
        ],
        "versions": len(versions),
        "deleted": len(index.get("deleted", [])),
        "live_blobs": len(live),
        "stored_blobs": len(stored),
        "stored_packs": pack_count,
        "packed_records": len(packed),
        "loose_blobs": len(loose),
        "pack_bytes": pack_bytes,
        "unreferenced_bytes": orphan_bytes,
        "problems": problems + repo.packs.problems,
    }
    if args.json:
        print(json.dumps(doc, indent=2, sort_keys=True))
        return 0
    print(f"repository:   {doc['repo']}")
    print(f"versions:     {doc['versions']} (deleted: {doc['deleted']})")
    print(
        f"blobs:        {doc['live_blobs']} live / {doc['stored_blobs']} stored "
        f"({doc['packed_records']} in {doc['stored_packs']} pack(s), "
        f"{doc['loose_blobs']} loose)"
    )
    print(f"index.json:   {state}" + (" -> rebuildable from versions/* metadata" if state != "ok" else ""))
    print("index can be rebuilt from:")
    for src in doc["index_rebuild_sources"]:
        print(f"  - {src}")
    if doc["unreferenced_bytes"]:
        print(f"unreferenced: {human_size(doc['unreferenced_bytes'])} (run 'snapvault gc')")
    for p in problems:
        warn(p)
    for p in repo.packs.problems:
        warn(p)
    return 0


def cmd_verify(args) -> int:
    from .objects import load_manifest
    from .packs import scan_pack

    repo = _repo(args.repo)
    bad = 0
    with repo.lock(shared=True):
        versions = [repo.resolve(args.version)] if args.version else repo.committed_versions()
        for version in versions:
            try:
                entries = load_manifest(version.dir, version.manifest_sha)
            except CorruptObject as exc:
                print(f"version {version.id}: manifest damaged: {exc}", file=sys.stderr)
                bad += 1
                continue
            seen = set()
            for e in entries:
                if e.sha256 in seen:
                    continue
                seen.add(e.sha256)
                try:
                    repo.verify_content(e.sha256, e.size)
                except CorruptObject as exc:
                    print(f"version {version.id}: {e.path}: {exc}", file=sys.stderr)
                    bad += 1
            if not args.quiet:
                print(f"version {version.id}: {len(entries)} file(s), {len(seen)} blob(s) verified")
        if not args.version:
            # Full repository check: every carrier must scan cleanly, even
            # records no live version references any more.
            for pack_id, path, _doc in repo.packs.iter_packs():
                try:
                    scan_pack(path)
                except Exception as exc:  # CorruptPack
                    print(str(exc), file=sys.stderr)
                    bad += 1
            for p in repo.packs.problems:
                print(p, file=sys.stderr)
                bad += 1
    return 1 if bad else 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="snapvault",
        description="Local, content-addressed snapshot store for raw experiment data.",
    )
    p.add_argument("--version", action="version", version=f"snapvault {__version__}")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("init", help="create a new repository")
    s.add_argument("repo", help="repository directory")
    s.set_defaults(func=cmd_init)

    s = sub.add_parser("backup", help="archive a source directory as a new version")
    s.add_argument("--repo", required=True, help="repository directory")
    s.add_argument("source", help="directory whose regular files are archived")
    s.add_argument("-m", "--message", default="", help="optional label")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_backup)

    s = sub.add_parser("list", help="list versions (index shown, rebuilt if needed)")
    s.add_argument("--repo", required=True)
    s.add_argument("--json", action="store_true")
    s.add_argument("--deleted", dest="show_deleted", action="store_true", help="show tombstones")
    s.set_defaults(func=cmd_list)

    s = sub.add_parser("show", help="show files recorded in a version")
    s.add_argument("--repo", required=True)
    s.add_argument("version", nargs="?", default="current")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_show)

    s = sub.add_parser("restore", help="restore a version or a single file")
    s.add_argument("--repo", required=True)
    s.add_argument("version", nargs="?", default="current")
    s.add_argument("-t", "--target", help="destination directory")
    s.add_argument("-f", "--file", help="restore only this relative path")
    s.add_argument("--to", help="explicit destination file (with --file)")
    s.add_argument("--no-overwrite", action="store_true")
    s.set_defaults(func=cmd_restore)

    s = sub.add_parser("delete", help="delete a version")
    s.add_argument("--repo", required=True)
    s.add_argument("version")
    s.set_defaults(func=cmd_delete)

    s = sub.add_parser("gc", help="free blobs and staging no longer referenced")
    s.add_argument("--repo", required=True)
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--force", action="store_true", help="collect even if some references are unreadable")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_gc)

    s = sub.add_parser("reindex", help="rebuild index.json from version metadata")
    s.add_argument("--repo", required=True)
    s.set_defaults(func=cmd_reindex)

    s = sub.add_parser("info", help="show repository health and how the index is rebuilt")
    s.add_argument("--repo", required=True)
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_info)

    s = sub.add_parser("verify", help="verify stored content against hashes")
    s.add_argument("--repo", required=True)
    s.add_argument("version", nargs="?")
    s.add_argument("-q", "--quiet", action="store_true")
    s.set_defaults(func=cmd_verify)

    return p


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except NotFoundError as exc:
        print(f"snapvault: {exc}", file=sys.stderr)
        return 1
    except UsageError as exc:
        print(f"snapvault: {exc}", file=sys.stderr)
        return 2
    except VaultError as exc:
        print(f"snapvault: {exc}", file=sys.stderr)
        return 1
    except BrokenPipeError:
        return 1
    except KeyboardInterrupt:
        print("snapvault: interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
