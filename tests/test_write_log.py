"""End-to-end tests for sequential write-log / block-delta image import."""
from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (
    REPO_ROOT,
    cli_ok,
    python_cli,
    run_cli,
    wait_for_file,
)
from snapvault.writelog import base_version_id, batch_version_id, parse_log_bytes

MiB = 1024 * 1024
KiB = 4096
BUDGET = 16 * MiB


def unique_regular_bytes(repo: str) -> tuple[int, int]:
    """Sum apparent regular-file bytes, counting each hard-linked inode once."""
    seen: set[tuple[int, int]] = set()
    total = 0
    count = 0
    for base, _dirs, files in os.walk(repo):
        for name in files:
            path = os.path.join(base, name)
            st = os.lstat(path)
            if not stat.S_ISREG(st.st_mode):
                continue
            key = (st.st_dev, st.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += st.st_size
            count += 1
    return total, count


def make_image_log(tmp: str, batches: int = 12, *, repeated_pages: bool = True):
    """Create an 8 MiB incompressible image and a JSON write log.

    Returns ``(source_dir, base_path, log_path, expected_images)`` where
    ``expected_images[i]`` is the image after batch ``i + 1``.
    """
    source = os.path.join(tmp, "device-source")
    os.makedirs(source, exist_ok=True)
    base_path = os.path.join(source, "base.img")
    base = random.Random(0x51A7).randbytes(8 * MiB)
    with open(base_path, "wb") as fh:
        fh.write(base)

    state = bytearray(base)
    expected: list[bytes] = []
    log_batches = []
    for i in range(batches):
        if repeated_pages:
            page_indices = (2000, 2001)
        else:
            page_indices = (100 + i * 6, 101 + i * 6)

        writes = []
        for j, page_index in enumerate(page_indices):
            payload = random.Random(0x9000 + i * 31 + j * 7).randbytes(KiB)
            offset = page_index * KiB
            state[offset : offset + KiB] = payload
            writes.append(
                {
                    "offset": offset,
                    "length": KiB,
                    "data": payload.hex(),
                }
            )
        expected.append(bytes(state))
        log_batches.append(
            {
                "sequence": i + 1,
                "id": f"batch-{i + 1:02d}",
                "writes": writes,
            }
        )

    log_path = os.path.join(source, "writes.json")
    with open(log_path, "w", encoding="utf-8") as fh:
        json.dump(
            {
                "format": "snapvault-write-log/1",
                "block_size": KiB,
                "image": "base.img",
                "batches": log_batches,
            },
            fh,
        )
        fh.write("\n")
    with open(log_path, "rb") as fh:
        log_digest = hashlib.sha256(fh.read()).hexdigest()
    import_id = "imp-" + log_digest[:16]
    return source, base_path, log_path, expected, import_id


class WriteLogImportTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="snapvault-write-log-")
        self.tmp = self._tmp.name
        self.repo = os.path.join(self.tmp, "repo")
        cli_ok(["init", self.repo])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def list_ids(self) -> list[str]:
        cp = cli_ok(["list", "--repo", self.repo, "--json"])
        return [v["id"] for v in json.loads(cp.stdout.decode())["versions"]]

    def restore_batch(self, version_id: str, index: int) -> bytes:
        target = os.path.join(self.tmp, f"restored-{index:02d}.raw")
        cli_ok(
            [
                "restore",
                "--repo",
                self.repo,
                version_id,
                "-f",
                "image.raw",
                "--to",
                target,
            ]
        )
        with open(target, "rb") as fh:
            return fh.read()

    def start_paused_import(self, log_path: str, base_path: str, pause_point: str):
        marker = os.path.join(self.tmp, "import-pause.marker")
        env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": pause_point,
            "SNAPVAULT_TEST_MARKER": marker,
        }
        proc = subprocess.Popen(
            python_cli()
            + [
                "import-log",
                "--repo",
                self.repo,
                log_path,
                "--base-image",
                base_path,
                "--image-name",
                "image.raw",
                "--json",
            ],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertTrue(wait_for_file(marker, timeout=60), "import did not reach pause point")
        return proc

    def test_twelve_batches_space_budget_delete_start_and_restore(self):
        _source, base_path, log_path, expected, import_id = make_image_log(self.tmp, 12)
        cp = cli_ok(
            [
                "import-log",
                "--repo",
                self.repo,
                log_path,
                "--base-image",
                base_path,
                "--image-name",
                "image.raw",
                "--json",
            ]
        )
        result = json.loads(cp.stdout.decode())
        batch_ids = result["versions"]
        baseline_id = result["baseline_version"]
        self.assertEqual(result["batches"], 12)
        self.assertEqual(len(batch_ids), 12)
        self.assertEqual(baseline_id, base_version_id(import_id))
        self.assertEqual(batch_ids[0], batch_version_id(import_id, 1))
        self.assertEqual(batch_ids[-1], batch_version_id(import_id, 12))
        self.assertEqual(self.list_ids(), [baseline_id, *batch_ids])

        # Every published batch is immediately a complete, byte-exact version.
        for i, vid in enumerate(batch_ids):
            self.assertEqual(self.restore_batch(vid, i + 1), expected[i], f"batch {i + 1}")

        # The starting version can be deleted while the twelve batch versions stay.
        cli_ok(["delete", "--repo", self.repo, baseline_id])
        gc_cp = cli_ok(["gc", "--repo", self.repo, "--json"])
        stats = json.loads(gc_cp.stdout.decode())
        self.assertFalse(stats["aborted"], stats)
        self.assertGreaterEqual(stats["orphan_blobs"], 2)
        self.assertGreaterEqual(stats["orphan_bytes"], 2 * KiB)
        self.assertEqual(self.list_ids(), batch_ids)

        total_bytes, regular_files = unique_regular_bytes(self.repo)
        self.assertLessEqual(
            total_bytes,
            BUDGET,
            f"repository uses {total_bytes / MiB:.2f} MiB unique ordinary bytes "
            f"({regular_files} files); limit is 16 MiB",
        )

        # GC did not damage any retained historical version.
        for i, vid in enumerate(batch_ids):
            self.assertEqual(self.restore_batch(vid, i + 101), expected[i], f"post-gc batch {i + 1}")
        verify = run_cli(["verify", "--repo", self.repo], timeout=120)
        self.assertEqual(verify.returncode, 0, verify.stderr.decode(errors="replace"))

    def test_killed_import_replays_same_log_after_source_directory_offline(self):
        source, base_path, log_path, expected, import_id = make_image_log(self.tmp, 12)
        proc = self.start_paused_import(
            log_path,
            base_path,
            "import-batch-precommit:6",
        )

        # Batches 1..5 are committed; batch 6 is only a private half batch and
        # must not be visible.
        visible = self.list_ids()
        baseline_id = base_version_id(import_id)
        batch6_id = batch_version_id(import_id, 6)
        self.assertEqual(visible, [baseline_id, *[batch_version_id(import_id, i) for i in range(1, 6)]])
        self.assertNotIn(batch6_id, visible)

        proc.kill()
        _out, err = proc.communicate(timeout=30)
        self.assertNotEqual(proc.returncode, 0)
        if err:
            # The child is SIGKILLed; stderr may contain only interpreter noise.
            pass

        # The original acquisition/source directory is now offline.
        shutil.rmtree(source)
        self.assertFalse(os.path.exists(log_path))
        self.assertFalse(os.path.exists(base_path))

        replay = cli_ok(
            [
                "import-log",
                "--repo",
                self.repo,
                log_path,
                "--base-image",
                base_path,
                "--image-name",
                "image.raw",
                "--json",
            ],
            timeout=180,
        )
        replay_doc = json.loads(replay.stdout.decode())
        self.assertEqual(replay_doc["import_id"], import_id)
        self.assertEqual(len(replay_doc["versions"]), 12)
        self.assertEqual(len(replay_doc["skipped_versions"]), 5)
        self.assertEqual(replay_doc["versions"][5], batch6_id)

        final_ids = self.list_ids()
        self.assertEqual(final_ids, [baseline_id, *replay_doc["versions"]])
        for i, vid in enumerate(replay_doc["versions"]):
            self.assertEqual(self.restore_batch(vid, i + 201), expected[i])

        gc = cli_ok(["gc", "--repo", self.repo, "--json"], timeout=120)
        self.assertEqual(json.loads(gc.stdout.decode())["aborted"], False)

    def test_stalled_next_batch_allows_start_delete_gc_and_resume(self):
        _source, base_path, log_path, expected, import_id = make_image_log(
            self.tmp, 13, repeated_pages=True
        )

        proc = self.start_paused_import(log_path, base_path, "import-batch-precommit:13")
        baseline_id = base_version_id(import_id)
        self.assertEqual(
            self.list_ids(),
            [baseline_id, *[batch_version_id(import_id, i) for i in range(1, 13)]],
        )

        # The next batch is stalled in a live process.  The duty officer can
        # delete the starting version and reclaim its unreferenced blocks.
        cli_ok(["delete", "--repo", self.repo, baseline_id])
        stats = json.loads(cli_ok(["gc", "--repo", self.repo, "--json"], timeout=120).stdout.decode())
        self.assertFalse(stats["aborted"], stats)
        self.assertGreaterEqual(stats["pinned_blobs"], 2)
        self.assertGreaterEqual(stats["orphan_bytes"], 2 * KiB)

        os.kill(proc.pid, signal.SIGCONT)
        out, err = proc.communicate(timeout=180)
        self.assertEqual(proc.returncode, 0, err.decode(errors="replace"))
        result = json.loads(out.decode())
        self.assertEqual(len(result["versions"]), 13)

        # Baseline deletion is durable; the 13 batch versions remain.
        ids = self.list_ids()
        self.assertEqual(len(ids), 13)
        self.assertNotIn(baseline_id, ids)
        self.assertEqual(self.restore_batch(result["versions"][-1], 301), expected[-1])

    def test_flexible_jsonl_batch_grouping(self):
        page = b"P" * KiB
        lines = []
        for batch_index in range(3):
            for page_index in (batch_index * 2, batch_index * 2 + 1):
                lines.append(
                    json.dumps(
                        {
                            "batch_index": batch_index + 1,
                            "byte_offset": page_index * KiB,
                            "data": page.hex(),
                        }
                    )
                )
        log = parse_log_bytes(("\n".join(lines) + "\n").encode(), "jsonl")
        self.assertEqual([b.sequence for b in log.batches], [1, 2, 3])
        self.assertEqual([len(b.writes) for b in log.batches], [2, 2, 2])
        self.assertEqual(log.batches[1].writes[0].offset, 2 * KiB)
        self.assertEqual(log.batches[1].writes[0].data, page)


if __name__ == "__main__":
    unittest.main()
