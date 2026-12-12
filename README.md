# snapvault

A local, content-addressed snapshot store for archiving raw experiment data.
Pure Python standard library (3.9+), no network, no third-party packages.

It archives every regular file under a working directory as a listable
version, keyed by relative path. The source directory is only ever read.
Versions can be restored whole or one file at a time, and old versions can be
deleted with the space actually reclaimed. Identical content — across paths
and across versions — is stored exactly once.

The design principle: **metadata is self-describing and rebuildable**. Any
derived state (`index.json`, the per-version reference index) can be
reconstructed from per-version metadata that is itself protected by a digest.
Content, once restored, is byte-for-byte what was archived.

---

## Quick start

```sh
python3 bin/snapvault init /data/vault
python3 bin/snapvault backup --repo /data/vault /data/run-001 -m "run 001 raw"
python3 bin/snapvault list   --repo /data/vault
python3 bin/snapvault show   --repo /data/vault current
python3 bin/snapvault restore --repo /data/vault <version> -t /data/restore-001
python3 bin/snapvault restore --repo /data/vault <version> -f nested/raw.bin --to /tmp/raw.bin
python3 bin/snapvault delete --repo /data/vault <version>
python3 bin/snapvault gc     --repo /data/vault
python3 bin/snapvault verify --repo /data/vault
python3 bin/snapvault info   --repo /data/vault
```

`VERSION` may be omitted or given as `current` / `latest` / `HEAD` for the
newest version. Exit codes: `0` success, `1` restore/verify failure or runtime
error, `2` usage error. Errors go to stderr.

Commands: `init`, `backup`, `list`, `show`, `restore`, `delete`, `gc`,
`verify`, `reindex`, `info`. Run `python3 bin/snapvault <cmd> --help` for
details. `list --deleted` shows tombstones; `gc --dry-run` previews; `gc
--force` overrides the safety refusal described below.

---

## Repository layout

```
<repo>/
  VERSION                 # format marker
  key                     # random repo id (guards against foreign index files)
  index.json              # compact derived cache: versions/head/tombstones only;
                          # the full refs map is reconstructed from metadata
  versions/<id>/
    manifest.json         # full path -> sha256/size/mode, or a digest-pinned
                          # delta containing only upserted/deleted paths
    objects/<aa>/<sha>.ref  # reference index for full manifests (secondary)
    refs.ok               # digest of the manifest the refs were built from
    commit.json           # the commit point; only this makes a version visible
  metadata/bases/<id>/    # ancestor metadata preserved when a tombstoned version
                          # is still needed to replay a live delta chain
  objects/<aa>/<sha256>   # global content store, one copy per distinct content
  tombstones/<id>.json    # durable deletion records, independent of index.json
  tmp/backup-<id>.*/      # private staging for an in-progress backup
  locks/repo.lock         # cross-process flock
```

The first incremental lineage uses a complete manifest as its base.  Later
backups compare their fully scanned entries with the immediately preceding
committed version and, when the update is genuinely small, write a canonical
JSON delta with `parent_version`, `parent_manifest_sha256`, `changes.upsert`
and `changes.delete`.  The delta bytes are covered by the commit digest just
like a full manifest; `show`, `restore`, `verify`, `list --json` and GC
reconstruct the complete path map by replaying the parent chain.  For the
representative workload (192 paths with 200-character names, two versions each
replacing one sample plus one deletion), the two delta manifests, their commit
records, the tombstone and the compact index total about 4.4 KiB, well below
16 KiB; the complete base manifest and blob bodies are outside that budget.

### Why restore is exact

Backup hashes each file's bytes and writes them into the global store, so
identical content at different paths or in different versions is hard-linked
to one blob. Restore streams each blob, hashing as it copies; a file is only
moved into place when both digest and size match. Relative path (including
non-UTF-8 name bytes) and permission bits come from the manifest, so restored
paths and bytes match the archive.

Symlinks are never followed and never archived; only regular files are.

---

## Consistency model

Every state change another process could observe happens under a short
exclusive `flock`; the expensive part of a backup (reading and hashing files)
happens outside it.

### Backup commit order

1. stream each file into private staging, `fsync`, hash;
2. hard-link the staged file into the global `objects/`;
3. under the lock, choose the preceding version and write either a complete
   `manifest.json` or a compact delta manifest (the commit digest pins it);
4. write `objects/**/*.ref` + `refs.ok` for full manifests (deltas rely on the
   pinned manifest chain);
5. **write `commit.json`** (the commit point);
6. rewrite the compact derived `index.json`; its full `refs` map is rebuilt
   from manifests when read.

- Crash before step 5: the version directory has no `commit.json`; `list`
  never shows it and `gc` removes it. **An interrupted backup is either fully
  visible or completely invisible.**
- Crash after step 5: the version is confirmed and is visible when the
  repository is reopened. `index.json` is derived and is rebuilt if missing.
- If a concurrent `gc` removed the backup's blobs while it was suspended, the
  backup re-publishes them from its private staging copies under the lock
  before committing, so **a published version is always fully restorable**.

### Delete

The tombstone `tombstones/<id>.json` is written and fsynced first, then the
version directory is atomically renamed to a trash name. From the moment the
tombstone exists the deletion is confirmed; `gc` then reclaims blobs that are
no longer referenced. If the process dies between steps, re-running `delete`
or `gc` finishes the job idempotently. A deleted version stays deleted even
if `index.json` is later replaced with an old copy.

If the deleted directory is an ancestor of a still-live delta chain, its
metadata is moved to `metadata/bases/<id>/` instead of being erased. It is not
a visible version (the tombstone still governs discovery and `restore`), but
the retained base/delta chain can still reconstruct later versions and GC can
compute their complete references. Leaf versions are trashed and removed as
before.

### Garbage collection

Under the lock, `gc` computes the blob references of every committed version
(manifest first, `.ref` as a fallback) and deletes unreferenced blobs that are
not pinned by a **live** backup. It also removes dead staging directories,
`.trash-*` leftovers, and tombstoned version directories. If a version's
manifest and reference index are both unreadable, `gc` refuses to delete
anything (a read error must never become data loss) unless `--force` is given.

### Pausing a large backup

Each file is pinned before its blob is published, and staging records its
PID and process start time. `gc` trusts a pin only while the owning process
is alive:

- a suspended backup never blocks `gc`;
- `gc` still frees content unrelated to that backup that has no references;
- when the backup resumes it re-publishes any blob that was collected, then
  commits normally, and the published version restores completely.

---

## Corruption handling

- **Whole-version restore** verifies every required blob first. If any is
  missing or corrupt, nothing is written: the destination is left untouched and
  stderr names the affected version and file, exit code 1.
- **Single-file restore** reads only that file's blob; damage elsewhere does
  not prevent it.
- Restore always writes to temporary files, fsyncs, and renames into place, so
  a failure never leaves a half-written file.

```
snapvault: refusing to restore version 3f2a...: required content is damaged
  version 3f2a...  file nested/raw.bin: corrupt object 9c1d...
  destination left unchanged
```

---

## The rebuildable index

`index.json` is only a cache. It can always be rebuilt from:

```
versions/*/commit.json                     # existence, order, manifest digest
versions/*/manifest.json                   # full path -> blob map, or a delta
                                           # with parent pointer + changes
metadata/bases/*/manifest.json             # ancestors preserved after deletion
versions/*/objects/**/<sha>.ref            # reference index (secondary)
tombstones/*.json                          # deletions
```

Delta manifests are replayed recursively through their parent pointers.  The
compact `index.json` stores only scalar version/tombstone state; `list`,
`show`, `restore`, `gc`, `verify` and `info` reconstruct the complete
reference maps from the pinned metadata.

### Identifying it

`snapvault info --repo R` prints `index.json: ok | missing | corrupt | stale |
rolled_back`:

- `missing` — the file is gone;
- `corrupt` — not valid JSON or not a snapvault index;
- `rolled_back` — the file is valid but lists fewer versions than are
  committed on disk (a stale copy was put back);
- `stale` — references or tombstones disagree with disk metadata;
- `ok` — matches the disk metadata.

The file itself declares `"kind": "snapvault-index"`, `"rebuildable": true`,
`"derived_from": [...]`, and a `repo_key` matching the repository's `key`
file, so a foreign index can be recognised too.

`list`, `show`, `restore` and `gc` check the index before use and rebuild it
automatically (with a warning on stderr) when it is missing, corrupt, stale,
or rolled back. Deleted versions are governed by `tombstones/`, so a rebuild
never resurrects them, and subsequent `gc` runs against the true references.
`snapvault reindex --repo R` forces a rebuild.

---

## Concurrency

Backup, delete, `gc`, and restore may run in separate processes at the same
time; they contend only for the short metadata lock. A suspended backup holds
no lock while reading source files. Restore and `verify` take a shared lock so
a concurrent `gc` cannot unlink a blob mid-read.

---

## Tests

```sh
./run_tests.sh        # readable per-test output, ~6-10 s
./run_tests.sh -q     # quiet
```

Standard-library `unittest` only; all data is created in temporary
directories; no network. The fixture is `tests/fixtures/sample_data/` (nested
directories, duplicate content, an empty file, a Unicode file name). The 29
tests cover whole-version and single-file restores with byte equality, an
unchanged source directory, cross-path and cross-version deduplication, real
space reclamation after delete, index rebuild from missing/corrupt/rolled-back
copies, deletions surviving index loss, corruption detection with an untouched
destination, a paused backup with a concurrent `gc`, recovery after
backup/delete/gc processes are killed mid-flight, and the 192-path/200-character
delta budget, an overlapping delete/delta-backup process, partial-delta
invisibility and chain-ancestor preservation.
