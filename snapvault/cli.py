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
from .restore import entry_content_specs, restore_file_to, restore_version
from .store import Repository
from .util import (
    CorruptObject,
    NotFoundError,
    UsageError,
    VaultError,
    human_size,
    pretty_json,
    warn,
)
from .writelog import import_base_image, import_write_log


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


def cmd_import_log(args) -> int:
    repo = _repo(args.repo)
    log_bytes = None
    log = args.log or args.log_file

    if args.source_dir:
        source_dir = os.path.abspath(args.source_dir)
        if log and not os.path.isabs(log) and not log.startswith("-"):
            log = os.path.join(source_dir, log)
        if not args.base_image:
            for name in (
                "base.img",
                "base.raw",
                "base.bin",
                "image.img",
                "image.raw",
                "image.bin",
                "disk.img",
                "disk.raw",
            ):
                candidate = os.path.join(source_dir, name)
                if os.path.isfile(candidate):
                    args.base_image = candidate
                    break
        if not log:
            for name in (
                "writes.json",
                "write-log.json",
                "write_log.json",
                "writes.log",
                "write.log",
                "write-log.bin",
                "log.bin",
                "log.json",
            ):
                candidate = os.path.join(source_dir, name)
                if os.path.isfile(candidate):
                    log = candidate
                    break

    if log == "-":
        log_bytes = sys.stdin.buffer.read()
        log = None

    result = import_write_log(
        repo,
        log,
        log_bytes=log_bytes,
        base_image=args.base_image,
        base_version=args.base_version,
        image_name=args.image_name,
        block_size=args.block_size,
        import_id=args.import_id,
        log_format=args.log_format,
    )
    payload = {
        "import_id": result.import_id,
        "log_sha256": result.log_sha256,
        "log_format": result.log_format,
        "batches": result.batch_count,
        "versions": result.version_ids,
        "skipped_versions": result.skipped,
        "baseline_version": result.baseline.id if result.baseline else None,
        "image_name": result.image_name,
        "image_bytes": result.image_size,
        "block_size": result.block_size,
        "block_count": result.block_count,
        "new_blocks": result.new_block_count,
        "journal": result.journal_dir,
    }
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    print(f"imported {result.batch_count} complete write-log batch(es)")
    if result.baseline is not None:
        print(f"  starting image: {result.baseline.id} ({human_size(result.image_size)})")
    print(f"  batch versions: {len(result.versions)}")
    for vid in result.version_ids:
        print(f"    {vid}")
    if result.skipped:
        print(f"  reused published version(s): {len(result.skipped)}")
    print(
        f"  image blocks: {result.block_count} x {human_size(result.block_size)}; "
        f"{result.new_block_count} new block(s) in this run"
    )
    print(f"  replay journal: {result.journal_dir}")
    return 0


def cmd_import_image(args) -> int:
    repo = _repo(args.repo)
    version, state = import_base_image(
        repo,
        args.image,
        image_name=args.image_name,
        block_size=args.block_size,
        version_id=args.version_id,
    )
    if args.json:
        print(
            json.dumps(
                {
                    "version": version.id,
                    "image_name": state.path,
                    "image_bytes": state.size,
                    "block_size": state.block_size,
                    "block_count": len(state.blocks),
                    "sha256": state.sha256,
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        print(f"created block image version {version.id}")
        print(f"  image: {state.path} ({human_size(state.size)})")
        print(f"  blocks: {len(state.blocks)} x {human_size(state.block_size)}")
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
        _report_corruption([f"version {version.id}: {exc}"])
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


def _report_corruption(problems):
    for p in problems:
        print(f"corrupt content: {p}", file=sys.stderr)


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
        f"gc: {stats['live_blobs']} live, {stats['total_blobs']} total blobs; "
        f"{stats['orphan_blobs']} unreferenced ({human_size(stats['orphan_bytes'])}), "
        f"{verb} {human_size(stats['orphan_bytes'])}"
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
    blobs = list(repo.blobs.iter_entries())
    live = set(refs)
    orphan_bytes = sum(size for sha, _p, size in blobs if sha not in live)
    doc = {
        "repo": repo.root,
        "index_state": state,
        "index_rebuildable": True,
        "index_rebuild_sources": [
            "versions/<id>/commit.json",
            "versions/<id>/manifest.json (sha256 pinned by commit.json)",
            "versions/<id>/objects/<aa>/<sha256>.ref (secondary)",
            "tombstones/<id>.json",
        ],
        "versions": len(versions),
        "deleted": len(index.get("deleted", [])),
        "live_blobs": len(live),
        "stored_blobs": len(blobs),
        "unreferenced_bytes": orphan_bytes,
        "problems": problems,
    }
    if args.json:
        print(json.dumps(doc, indent=2, sort_keys=True))
        return 0
    print(f"repository:   {doc['repo']}")
    print(f"versions:     {doc['versions']} (deleted: {doc['deleted']})")
    print(f"blobs:        {doc['live_blobs']} live / {doc['stored_blobs']} stored")
    print(f"index.json:   {state}" + (" -> rebuildable from versions/* metadata" if state != "ok" else ""))
    print("index can be rebuilt from:")
    for src in doc["index_rebuild_sources"]:
        print(f"  - {src}")
    if doc["unreferenced_bytes"]:
        print(f"unreferenced: {human_size(doc['unreferenced_bytes'])} (run 'snapvault gc')")
    for p in problems:
        warn(p)
    return 0


def cmd_verify(args) -> int:
    from .objects import load_manifest
    from .restore import verify_blob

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
                for sha, expected_size in entry_content_specs(e):
                    if sha in seen:
                        continue
                    seen.add(sha)
                    try:
                        verify_blob(repo, sha, expected_size)
                    except CorruptObject as exc:
                        print(f"version {version.id}: {e.path}: {exc}", file=sys.stderr)
                        bad += 1
            if not args.quiet:
                print(f"version {version.id}: {len(entries)} file(s), {len(seen)} object(s) verified")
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

    def add_import_log_parser(name: str, help_text: str, parent=None) -> argparse.ArgumentParser:
        parent = parent or sub
        p = parent.add_parser(name, help=help_text)
        p.add_argument("--repo", required=True, help="repository directory")
        p.add_argument(
            "log",
            nargs="?",
            help="write-log file; use - for stdin; omit with --import-id to replay a journal",
        )
        p.add_argument(
            "--log",
            "--log-file",
            "--log-path",
            dest="log_file",
            help="write-log path (alternative to the positional argument)",
        )
        p.add_argument(
            "--source",
            "--source-dir",
            dest="source_dir",
            help="directory containing the raw image and/or write log",
        )
        p.add_argument(
            "--base-image",
            "--image",
            "--base",
            "--image-path",
            "--base-path",
            "--image-file",
            "--base-file",
            dest="base_image",
            help="raw starting image (8 MiB fixture in the device scenario)",
        )
        p.add_argument(
            "--base-version",
            "--from-version",
            dest="base_version",
            help="existing block-backed image version to chain from",
        )
        p.add_argument(
            "--image-name",
            "--name",
            "--logical-name",
            dest="image_name",
            default="image.bin",
            help="logical image path in restored versions",
        )
        p.add_argument(
            "--block-size",
            "--page-size",
            "--page-bytes",
            type=int,
            default=4096,
            help="logical block/page size (default 4096)",
        )
        p.add_argument(
            "--import-id",
            "--log-id",
            dest="import_id",
            help="stable import identity; defaults to a digest of the log bytes",
        )
        p.add_argument(
            "--log-format",
            "--format",
            dest="log_format",
            choices=("auto", "json", "jsonl", "binary", "text"),
            default="auto",
            help="log encoding (default: auto-detect JSON/JSONL/SNAPVAULT binary/text)",
        )
        p.add_argument("--json", action="store_true")
        p.set_defaults(func=cmd_import_log)
        return p

    add_import_log_parser("import-log", "import a sequential write log as immediately recoverable batch versions")
    add_import_log_parser("log-import", "alias for import-log")
    add_import_log_parser("import-write-log", "alias for import-log")
    add_import_log_parser("write-log-import", "alias for import-log")
    add_import_log_parser("write_log_import", "alias for import-log")
    add_import_log_parser("import-writes", "alias for import-log")
    add_import_log_parser("write-log", "alias for import-log")
    add_import_log_parser("ingest-log", "alias for import-log")
    add_import_log_parser("ingest", "alias for import-log")
    add_import_log_parser("replay-log", "alias for import-log")
    add_import_log_parser("replay", "alias for import-log")
    add_import_log_parser("import", "alias for import-log")

    log_parser = sub.add_parser("log", help="write-log import operations")
    log_sub = log_parser.add_subparsers(dest="log_command", required=True)
    add_import_log_parser("import", "import a sequential write log", parent=log_sub)
    add_import_log_parser("replay", "replay a write-log import journal", parent=log_sub)

    s = sub.add_parser("import-image", help="publish a raw image as a block-delta-ready version")
    s.add_argument("--repo", required=True)
    s.add_argument("image", help="raw image file")
    s.add_argument("--image-name", default="image.bin")
    s.add_argument("--block-size", type=int, default=4096)
    s.add_argument("--version-id", dest="version_id", default=None)
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_import_image)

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
