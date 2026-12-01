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
  index.json              # derived: versions, references, tombstones (rebuildable)
  versions/<id>/
    manifest.json         # path -> sha256 / size / mode for every file
    refs.json             # single-file reference index derived from the manifest
    commit.json           # the commit point; only this makes a version visible
  packs/<aa>/<id>.pack    # packed carrier: many small blobs in one file
  packs/<aa>/<id>.idx     # offset index, fully rebuildable by scanning the .pack
  objects/<aa>/<sha256>   # loose store for large blobs and pre-pack repositories
  tombstones/<id>.json    # durable deletion records, independent of index.json
  tmp/backup-<id>.*/      # private staging for an in-progress backup
  locks/repo.lock         # cross-process flock
```

Repositories written by older releases used `versions/<id>/objects/<aa>/<sha>.ref`
(one reference file per blob) plus a `refs.ok` marker and stored every blob
loosely. Those repositories keep working unchanged: the old reference trees and
loose blobs are still read, restored and collected, and new backups in the same
repository use the packed layout. The manifest has always been the
authoritative, digest-pinned source, so both layouts rebuild identically.

### Why small files are cheap to archive

A blob of at most 1 MiB is appended to a **pack carrier** instead of getting its
own inode. Each carrier is one self-describing file (`SP1` records carrying an
embedded length and per-record sha256) with a rebuildable offset index. Archiving
200 distinct 1 KiB files into an empty repository therefore creates one carrier
plus one index, instead of 200 blob files and 200 reference files; the whole
repository stays well under 40 files and directories. Blobs larger than the
packing threshold stay loose so a big file never has to be rewritten when a
carrier is compacted. Identical content is still stored exactly once, whether it
lands in a carrier or in the loose store.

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

1. stream each file into private staging, `fsync`, hash, and pin its name;
2. take the short exclusive lock and publish: small staged blobs are grouped
   into pack carriers (`packs/**/*.pack` + rebuildable `.idx`), large blobs are
   published loose; content already present anywhere is shared, not rewritten;
3. write `manifest.json`;
4. write the single-file `refs.json`;
5. **write `commit.json`** (the commit point);
6. rewrite the derived `index.json`.

Nothing global is published before step 2, so the expensive read/hash phase
holds no lock and a concurrent `gc` cannot race a half-published blob.

- Crash before step 5: the version directory has no `commit.json`; `list`
  never shows it and `gc` removes it together with its staging. **An
  interrupted backup is either fully visible or completely invisible.**
- Crash after step 5: the version is confirmed and is visible when the
  repository is reopened. `index.json` is derived and is rebuilt if missing.
- The locked publication reuses the private staging copies, so even if a
  concurrent `gc` collected an unreferenced loose blob while the backup was
  suspended, every object a committed version references is republished first;
  **a published version is always fully restorable**.

### Delete

The tombstone `tombstones/<id>.json` is written and fsynced first, then the
version directory is atomically renamed to a trash name. From the moment the
tombstone exists the deletion is confirmed; `gc` then reclaims blobs that are
no longer referenced. If the process dies between steps, re-running `delete`
or `gc` finishes the job idempotently. A deleted version stays deleted even
if `index.json` is later replaced with an old copy.

### Garbage collection

Under the lock, `gc` first fully scans every pack carrier (all embedded record
digests and the carrier digest) and computes the blob references of every
committed version (manifest first, `refs.json` / legacy `.ref` as a fallback).
A structurally damaged carrier, or a version whose manifest and reference
index are both unreadable, makes `gc` refuse to delete or rewrite anything — a
read error must never become data loss — unless `--force` is given.

Each carrier is then classified:

- **dead** — none of its records have a live reference: the carrier and its
  index are deleted;
- **fully live** — every record is still referenced: left untouched;
- **mixed** — some records are dead: the carrier is rewritten with only the
  live records, then the old one is unlinked.

Loose blobs with no live reference are deleted, as are dead staging
directories, `.trash-*` leftovers and tombstoned version directories. A
compaction writes and indexes the replacement carrier before removing the old
one, so if the process is killed mid-`gc` the store stays consistent: surviving
versions restore after reopen and re-running `gc` converges (a harmless
duplicate carrier, if any, is collected on the next pass).

### Pausing a large backup

Each file is pinned by name while it is staged, and staging records its PID and
process start time. `gc` trusts a pin only while the owning process is alive:

- a suspended backup never blocks `gc`;
- `gc` still frees content unrelated to that backup that has no references;
- when the backup resumes it publishes from its still-intact staging copies,
  then commits normally, and the published version restores completely.

---

## Corruption handling

- **Whole-version restore** verifies every required blob first. If any is
  missing or corrupt, nothing is written: the destination is left untouched and
  stderr names the affected version and file, exit code 1.
- **Single-file restore** reads and verifies only that file's record — for a
  packed blob that is one offset/length span inside the carrier, hashed as it is
  copied — so damage to another blob, even in the *same* carrier, does not
  prevent it. If the selected content itself is damaged, stderr lists every
  version and path that references it and the original destination is kept.
- Restore always writes to temporary files, fsyncs, and renames into place, so
  a failure never leaves a half-written file.

```
snapvault: refusing to restore version 3f2a... file nested/raw.bin: required content is damaged
  version 3f2a...  file nested/raw.bin: corrupt object 9c1d...: digest mismatch
  also referenced by version 71be...  file copy/raw.bin
  destination left unchanged
```

---

## The rebuildable index

`index.json` is only a cache. It can always be rebuilt from:

```
versions/*/commit.json                     # existence, order, manifest digest
versions/*/manifest.json                   # path -> blob map (digest-pinned)
versions/*/refs.json                       # compact reference index (secondary)
versions/*/objects/**/<sha>.ref            # legacy reference index (secondary)
packs/**/*.idx                             # rebuilt from the .pack carrier itself
tombstones/*.json                          # deletions
```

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
directories, duplicate content, an empty file, a Unicode file name). The suite
covers whole-version and single-file restores with byte equality, an unchanged
source directory, cross-path and cross-version deduplication, the 40-entry
inode budget for 200 distinct 1 KiB files, mixed live/dead carrier compaction
with real space reclamation, pack-index rebuild from a lost or corrupt `.idx`,
`gc` refusal on a damaged carrier, index rebuild from missing/corrupt/
rolled-back copies, deletions surviving index loss, corruption detection with
an untouched destination and full affected-version reporting, pre-pack and
packed versions coexisting in one repository, a paused backup with a
concurrent `gc`, and recovery after backup/delete/gc processes are killed
mid-flight (including a `gc` killed while compacting).
