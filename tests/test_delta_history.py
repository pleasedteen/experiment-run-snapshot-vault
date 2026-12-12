"""Regression tests for compact version-metadata delta retention.

The scenario in the task uses roughly 192 sample paths with ~200-character
irregular names.  One complete base manifest is retained; each later version
stores only its one-sample change.  The extra metadata for the two additions,
the deletion record and the compact derived index must stay below 16 KiB, and
the repository must recover and restore through a new process.
"""
from __future__ import annotations

import json
import os
import random
import signal
import string
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (  # noqa: E402
    REPO_ROOT,
    cli_ok,
    python_cli,
    run_cli,
    tree_bytes,
    wait_for_file,
)

ALPHABET = string.ascii_letters + string.digits


def make_long_profile(root: Path, count: int = 192, name_length: int = 200, seed: int = 1234) -> list[str]:
    root.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    names = []
    for i in range(count):
        name = "".join(rng.choice(ALPHABET) for _ in range(name_length - 4)) + ".dat"
        names.append(name)
        payload = f"base sample {i}\n".encode("utf-8") * 8
        (root / name).write_bytes(payload)
    return names


def metadata_bytes_outside(repo: Path, excluded_version_ids: set[str]) -> int:
    total = 0
    for path in repo.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(repo).as_posix()
        if rel == "objects" or rel.startswith("objects/"):
            # File bodies are the experiment content, explicitly excluded.
            continue
        if any(
            rel == f"versions/{vid}" or rel.startswith(f"versions/{vid}/")
            for vid in excluded_version_ids
        ):
            # The one complete base manifest/tree is the retained 底本.
            continue
        total += path.stat().st_size
    return total


class DeltaHistoryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="snapvault-delta-test-")
        self.tmp = Path(self._tmp.name)
        self.repo = self.tmp / "repo"
        cli_ok(["init", str(self.repo)])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def backup(self, source: Path, message: str = "") -> str:
        cp = cli_ok(
            ["backup", "--repo", str(self.repo), str(source), "-m", message, "--json"]
        )
        return json.loads(cp.stdout.decode())["version"]

    def list_json(self) -> dict:
        cp = cli_ok(["list", "--repo", str(self.repo), "--json"])
        return json.loads(cp.stdout.decode())

    def restore(self, vid: str, destination: Path) -> dict[str, bytes]:
        cli_ok(["restore", "--repo", str(self.repo), vid, "-t", str(destination)])
        return tree_bytes(str(destination))

    def test_two_one_sample_deltas_and_deletion_fit_16k_and_recover(self) -> None:
        profile = self.tmp / "profile"
        names = make_long_profile(profile, count=192, name_length=200)
        self.assertEqual([len(n) for n in names[:3]], [200, 200, 200])

        # An older unrelated version exists before the complete profile base.
        old_source = self.tmp / "old-source"
        old_source.mkdir()
        (old_source / "old-version.txt").write_bytes(b"old unrelated experiment\n")
        old_vid = self.backup(old_source, "old version deleted by another process")

        # This is the one complete metadata base for the 192-sample lineage.
        base_vid = self.backup(profile, "complete 192-sample base")
        expected_base = tree_bytes(str(profile))

        first_payload = b"first replacement payload for sample zero\n" * 12
        (profile / names[0]).write_bytes(first_payload)
        expected_v1 = dict(expected_base)
        expected_v1[names[0]] = first_payload
        v1_vid = self.backup(profile, "replace one sample #0")

        # A separate OS process performs the confirmed deletion while the
        # two-version history is being archived.
        delete_cp = run_cli(["delete", "--repo", str(self.repo), old_vid])
        self.assertEqual(delete_cp.returncode, 0, delete_cp.stderr.decode())

        second_payload = b"second replacement payload for sample one\n" * 12
        (profile / names[1]).write_bytes(second_payload)
        expected_v2 = dict(expected_v1)
        expected_v2[names[1]] = second_payload
        v2_vid = self.backup(profile, "replace one sample #1")

        # The budget counts retained metadata only: no blob bodies and no
        # the complete original base version directory.
        history_size = metadata_bytes_outside(self.repo, {base_vid})
        self.assertLessEqual(
            history_size,
            16 * 1024,
            f"compact history metadata is {history_size} bytes",
        )

        delta_manifest_sizes = [
            (self.repo / "versions" / vid / "manifest.json").stat().st_size
            for vid in (v1_vid, v2_vid)
        ]
        self.assertLess(sum(delta_manifest_sizes), 4 * 1024)
        self.assertTrue(all(size < 2 * 1024 for size in delta_manifest_sizes))

        index = self.list_json()
        self.assertEqual(
            [v["id"] for v in index["versions"]],
            [base_vid, v1_vid, v2_vid],
        )
        self.assertEqual([d["id"] for d in index["deleted"]], [old_vid])
        # The rebuilt CLI index still exposes complete path->blob references.
        self.assertEqual(len(index["refs"][v2_vid]), 192)

        # Workstation interruption/reopen: the derived index is gone and a new
        # process rebuilds the repository from base + deltas + content.
        (self.repo / "index.json").unlink()
        reopened = self.list_json()
        self.assertEqual(
            [v["id"] for v in reopened["versions"]],
            [base_vid, v1_vid, v2_vid],
        )
        self.assertEqual([d["id"] for d in reopened["deleted"]], [old_vid])

        self.assertEqual(self.restore(base_vid, self.tmp / "restore-base"), expected_base)
        self.assertEqual(self.restore(v1_vid, self.tmp / "restore-v1"), expected_v1)
        self.assertEqual(self.restore(v2_vid, self.tmp / "restore-v2"), expected_v2)

        gone = run_cli(
            ["restore", "--repo", str(self.repo), old_vid, "-t", str(self.tmp / "gone")]
        )
        self.assertNotEqual(gone.returncode, 0)
        self.assertIn(b"no such version", gone.stderr)

        # Archiving continues after recovery and the new delta chains correctly.
        third_payload = b"post-recovery replacement for sample two\n" * 12
        (profile / names[2]).write_bytes(third_payload)
        expected_v3 = dict(expected_v2)
        expected_v3[names[2]] = third_payload
        v3_vid = self.backup(profile, "continue archiving after reopen")
        self.assertEqual(self.restore(v3_vid, self.tmp / "restore-v3"), expected_v3)
        final_index = self.list_json()
        self.assertEqual(
            [v["id"] for v in final_index["versions"]],
            [base_vid, v1_vid, v2_vid, v3_vid],
        )

    def test_concurrent_delete_process_overlaps_second_delta(self) -> None:
        profile = self.tmp / "concurrent-profile"
        names = make_long_profile(profile, count=24, name_length=200, seed=99)

        old_source = self.tmp / "concurrent-old-source"
        old_source.mkdir()
        (old_source / "old-version.txt").write_bytes(b"concurrently deleted old version\n")
        old_vid = self.backup(old_source, "old version")
        base_vid = self.backup(profile, "concurrent profile base")

        (profile / names[0]).write_bytes(b"concurrent first replacement\n" * 10)
        v1_vid = self.backup(profile, "first replacement")
        (profile / names[1]).write_bytes(b"concurrent second replacement\n" * 10)
        expected_v2 = tree_bytes(str(profile))

        delete_marker = self.tmp / "concurrent-delete-marker"
        delete_env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": "after-tombstone",
            "SNAPVAULT_TEST_MARKER": str(delete_marker),
        }
        delete_proc = subprocess.Popen(
            python_cli() + ["delete", "--repo", str(self.repo), old_vid],
            cwd=REPO_ROOT,
            env=delete_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        v2_vid = None
        backup_proc = None
        try:
            self.assertTrue(wait_for_file(delete_marker, timeout=60), "delete did not pause")

            backup_marker = self.tmp / "concurrent-backup-marker"
            backup_env = {
                **os.environ,
                "SNAPVAULT_TEST_PAUSE_AT": "after-file:12",
                "SNAPVAULT_TEST_MARKER": str(backup_marker),
            }
            backup_proc = subprocess.Popen(
                python_cli()
                + [
                    "backup",
                    "--repo",
                    str(self.repo),
                    str(profile),
                    "-m",
                    "second replacement",
                    "--json",
                ],
                cwd=REPO_ROOT,
                env=backup_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            self.assertTrue(wait_for_file(backup_marker, timeout=60), "backup did not pause")

            # Let the confirmed deletion finish and release the metadata lock.
            os.kill(delete_proc.pid, signal.SIGCONT)
            _delete_out, delete_err = delete_proc.communicate(timeout=60)
            self.assertEqual(delete_proc.returncode, 0, delete_err.decode())

            # The backup was still scanning outside the lock; resume its commit.
            os.kill(backup_proc.pid, signal.SIGCONT)
            backup_out, backup_err = backup_proc.communicate(timeout=60)
            self.assertEqual(backup_proc.returncode, 0, backup_err.decode())
            v2_vid = json.loads(backup_out.decode())["version"]
        finally:
            if backup_proc is not None and backup_proc.poll() is None:
                backup_proc.kill()
                backup_proc.communicate(timeout=30)
            if delete_proc.poll() is None:
                delete_proc.kill()
                delete_proc.communicate(timeout=30)

        index = self.list_json()
        self.assertEqual([v["id"] for v in index["versions"]], [base_vid, v1_vid, v2_vid])
        self.assertEqual([d["id"] for d in index["deleted"]], [old_vid])
        self.assertEqual(self.restore(v2_vid, self.tmp / "concurrent-restore"), expected_v2)

    def test_partial_final_delta_before_commit_is_invisible_then_completes(self) -> None:
        profile = self.tmp / "partial-profile"
        names = make_long_profile(profile, count=8, name_length=200, seed=4321)
        base_vid = self.backup(profile, "partial base")

        (profile / names[0]).write_bytes(b"first partial-chain replacement\n" * 10)
        v1_vid = self.backup(profile, "complete first delta")
        expected_v1 = tree_bytes(str(profile))

        (profile / names[1]).write_bytes(b"interrupted second replacement\n" * 10)
        marker = self.tmp / "delta-pause-marker"
        env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": "after-manifest",
            "SNAPVAULT_TEST_MARKER": str(marker),
        }
        proc = subprocess.Popen(
            python_cli()
            + ["backup", "--repo", str(self.repo), str(profile), "-m", "partial last"],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self.assertTrue(wait_for_file(marker, timeout=60), "delta backup did not pause")
            proc.kill()
            stdout, stderr = proc.communicate(timeout=30)
            self.assertNotEqual(proc.returncode, 0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=30)

        visible = self.list_json()
        self.assertEqual([v["id"] for v in visible["versions"]], [base_vid, v1_vid])

        # GC removes the abandoned pre-commit version directory and staging.
        gc = cli_ok(["gc", "--repo", str(self.repo), "--json"])
        gc_doc = json.loads(gc.stdout.decode())
        self.assertFalse(gc_doc.get("aborted"))
        self.assertEqual([v["id"] for v in self.list_json()["versions"]], [base_vid, v1_vid])

        # The same fully received update can now be archived and restored.
        v2_vid = self.backup(profile, "complete second delta")
        expected_v2 = tree_bytes(str(profile))
        self.assertEqual(self.restore(v1_vid, self.tmp / "partial-restore-v1"), expected_v1)
        self.assertEqual(self.restore(v2_vid, self.tmp / "partial-restore-v2"), expected_v2)

    def test_deleting_chain_ancestor_preserves_replay_base_for_live_deltas(self) -> None:
        source = self.tmp / "chain-source"
        source.mkdir()
        for name, payload in {
            "a.txt": b"base-a",
            "b.txt": b"base-b",
            "c.txt": b"base-c",
        }.items():
            (source / name).write_bytes(payload)
        base_vid = self.backup(source, "chain base")

        (source / "a.txt").write_bytes(b"changed-a-v1")
        v1_vid = self.backup(source, "delta a")
        expected_v1 = {"a.txt": b"changed-a-v1", "b.txt": b"base-b", "c.txt": b"base-c"}

        (source / "b.txt").write_bytes(b"changed-b-v2")
        v2_vid = self.backup(source, "delta b")
        expected_v2 = dict(expected_v1)
        expected_v2["b.txt"] = b"changed-b-v2"

        cli_ok(["delete", "--repo", str(self.repo), base_vid])
        index = self.list_json()
        self.assertEqual([v["id"] for v in index["versions"]], [v1_vid, v2_vid])
        self.assertEqual([d["id"] for d in index["deleted"]], [base_vid])
        self.assertTrue((self.repo / "metadata" / "bases" / base_vid / "manifest.json").is_file())
        self.assertFalse((self.repo / "versions" / base_vid).exists())

        gc = cli_ok(["gc", "--repo", str(self.repo), "--json"])
        gc_doc = json.loads(gc.stdout.decode())
        self.assertFalse(gc_doc.get("aborted"), gc.stderr.decode())

        self.assertEqual(self.restore(v1_vid, self.tmp / "chain-v1"), expected_v1)
        self.assertEqual(self.restore(v2_vid, self.tmp / "chain-v2"), expected_v2)
        missing = run_cli(
            ["restore", "--repo", str(self.repo), base_vid, "-t", str(self.tmp / "base-gone")]
        )
        self.assertNotEqual(missing.returncode, 0)


if __name__ == "__main__":
    unittest.main()
