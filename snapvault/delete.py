"""Version deletion (logically immediate, crash-safe)."""
from __future__ import annotations

import os

from .store import Repository, VersionMeta
from .util import NotFoundError, fsync_dir, new_id, rmtree_quiet, test_pause, warn


def delete_version(repo: Repository, vid: str) -> VersionMeta:
    """Delete a version.

    Protocol (each step is idempotent so a killed delete can simply be re-run
    or completed by gc):
      1. write tombstones/<id>.json      -> the deletion is now durable and the
         blob references of this version disappear from gc's view
      2. rename versions/<id> to versions/.trash-<id>.<rnd>  (atomic)
      3. update index.json                (derived; optional)
      4. remove the trash directory        (space reclaim; gc also does this)
    """
    trash = None
    with repo.lock():
        tombstone = repo.tombstone_for(vid)
        try:
            version = repo.get_version(vid)
        except NotFoundError:
            if tombstone is None:
                raise
            # A previous delete died after step 1: finish it.
            leftover = os.path.join(repo.versions_root, vid)
            if os.path.isdir(leftover) and not os.path.islink(leftover):
                if repo.preserve_tombstoned_version(vid):
                    pass
                else:
                    trash = os.path.join(
                        repo.versions_root, f".trash-{vid}.{new_id()[:6]}"
                    )
                    os.rename(leftover, trash)
            repo.update_index_after_delete(vid, tombstone.get("reason", "deleted"))
            version = None
        else:
            repo.write_tombstone(vid, "deleted by user")
            test_pause("after-tombstone", 0)
            if repo.preserve_tombstoned_version(vid):
                # A live delta chain still needs this metadata as its parent.
                # The version itself is tombstoned and no longer visible; the
                # preserved directory is only a replay base under metadata/.
                pass
            else:
                trash = os.path.join(repo.versions_root, f".trash-{vid}.{new_id()[:6]}")
                os.rename(version.dir, trash)
                fsync_dir(repo.versions_root)
            repo.update_index_after_delete(vid, "deleted by user")
    if trash is not None:
        try:
            rmtree_quiet(trash)
        except OSError as exc:  # pragma: no cover - best effort
            warn(f"could not remove trash {trash}: {exc}")
    if version is None:
        raise NotFoundError(f"no such version: {vid}")
    return version
