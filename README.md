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

Commands: `init`, `backup`, `import-log` (with aliases `import`,
`import-write-log`, `write-log`, `ingest-log`, `replay-log`, ...),
`import-image`, `list`, `show`, `restore`, `delete`, `gc`, `verify`,
`reindex`, `info`. Run `python3 bin/snapvault <cmd> --help` for details.
`list --deleted` shows tombstones; `gc --dry-run` previews; `gc
--force` overrides the safety refusal described below.

---

## Write-log image import

A raw acquisition image can be updated by a sequential write log. Each log
batch contains ordered byte-range overwrites; ranges may repeat. Every complete
batch is published as its own recoverable version. The image is split into
fixed 4 KiB content-addressed blocks, so a batch that changes two pages stores
only those two new blocks instead of another 8 MiB image.

Canonical JSON log format (hex payload is the default for string data):

```json
{
  "format": "snapvault-write-log/1",
  "block_size": 4096,
  "batches": [
    {
      "sequence": 1,
      "id": "batch-01",
      "writes": [
        {"offset": 0, "length": 4096, "data": "<8192 hex characters>"},
        {"offset": 12288, "data": "<8192 hex characters>"}
      ]
    }
  ]
}
```

String payloads may also use `"encoding": "base64"`; payloads may be JSON byte
arrays or `{"data_path": "page.bin"}` references relative to the log
directory. JSONL write records and the self-describing `SNAPVAULT-WRITE-LOG-1`
binary framing are auto-detected as well.

```sh
python3 bin/snapvault init /data/vault
python3 bin/snapvault import-log --repo /data/vault \
    /data/device/writes.json \
    --base-image /data/device/base.img \
    --image-name image.raw --json
```

The first import publishes a deterministic starting version
`<import-id>-base`; batch versions are `<import-id>-batch-0001`,
`<import-id>-batch-0002`, ... . The import id defaults to a digest of the log
bytes and can be forced with `--import-id`. The normal `restore` command
reconstructs the complete logical image and verifies every block:

```sh
python3 bin/snapvault restore --repo /data/vault \
    <import-id>-batch-0012 -f image.raw --to /data/recovered/image.raw
```

### Crash and offline replay

The log bytes and a session record are durably copied to
`imports/<import-id>/` before batches are processed. A batch becomes visible
only when its `commit.json` is atomically written; a killed or partial batch
is therefore invisible and is rebuilt on replay. Re-running the same log uses
the same deterministic version ids: committed batches are recognized and
reused, so published versions never acquire replacement ids. If the original
source directory is offline, re-running the original log path finds the cached
journal automatically; `--import-id <id>` can also replay a journal directly.

The starting/base version is an ordinary version and can be deleted while a
later batch is still being transmitted. `gc` computes references from the
block maps in all committed batch manifests and keeps every block reachable by
a retained batch; blocks used only by the deleted start version are reclaimed.
A live importer's private staging pins protect its in-flight blocks using the
same PID/start-time lease rules as ordinary backups.

For an 8 MiB incompressible image with 12 batches, each overwriting two 4 KiB
pages, retaining the 12 batch versions and running `gc` leaves roughly one
base-sized block set plus 24 changed pages. The acceptance test measures the
repository as the sum of unique regular-file `st_size` values (hard-linked
inodes counted once) and asserts the total is at most 16 MiB.

---

## Repository layout

```
<repo>/
  VERSION                 # format marker
  key                     # random repo id (guards against foreign index files)
  index.json              # derived: versions, references, tombstones (rebuildable)
  versions/<id>/
    manifest.json         # path -> sha256 / size / mode for every file
    objects/<aa>/<sha>.ref  # reference index derived from the manifest (secondary)
    refs.ok               # digest of the manifest the refs were built from
    commit.json           # the commit point; only this makes a version visible
  objects/<aa>/<sha256>   # global content store, one copy per distinct content
  tombstones/<id>.json    # durable deletion records, independent of index.json
  imports/<import-id>/    # write-log copies and replay/session state
  tmp/backup-<id>.*/      # private staging for an in-progress backup/import
  locks/repo.lock         # cross-process flock
```

Block-delta image versions use the same `manifest.json`; a file entry may
additionally contain `"block_size": 4096` and `"blocks": [<sha256>, ...]`.
Each listed hash is a normal global content object under `objects/`, so the
existing manifest digest, restore verification, delete tombstones, and GC
reference calculation all apply to image blocks.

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
3. write `manifest.json`;
4. write `objects/**/*.ref` + `refs.ok`;
5. **write `commit.json`** (the commit point);
6. rewrite the derived `index.json`.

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
versions/*/manifest.json                   # path -> blob map (digest-pinned)
versions/*/objects/**/<sha>.ref            # reference index (secondary)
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
source directory, cross-path and cross-version deduplication, real space
reclamation after delete, index rebuild from missing/corrupt/rolled-back
copies, deletions surviving index loss, corruption detection with an untouched
destination, a paused backup with a concurrent `gc`, and recovery after
backup/delete/gc processes are killed mid-flight. `tests/test_write_log.py`
adds the 8 MiB / 12-batch / two-4-KiB-page budget case (unique hard-linked
byte count at most 16 MiB), byte-exact restore of every batch, deletion of the
starting version during a stalled thirteenth batch with live-pin GC and
resume, and SIGKILL recovery plus replay from the cached journal after the
original source directory is removed.
