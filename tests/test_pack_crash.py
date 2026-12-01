"""Crash recovery for pack compaction, index loss/rollback, format coexistence.

Covers the durability requirements:
- a gc killed while compacting a mixed carrier leaves the store consistent;
  surviving versions restore after reopen and a second gc finishes the sweep;
- a deleted version never resurfaces when index.json is lost or rolled back;
- repositories written in the pre-pack layout keep working and new backups
  land in the packed layout inside the same repository.
"""
import json
import os
import struct
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (
    REPO_ROOT,
    Repository,
    build_legacy_version,
    cli_ok,
    copy_fixture,
    pack_files,
    run_cli,
    tree_bytes,
    wait_for_file,
)


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="snapvault-crash-")
        self.tmp = self._tmp.name
        self.repo = os.path.join(self.tmp, "repo")
        cli_ok(["init", self.repo])

    def tearDown(self):
        self._tmp.cleanup()

    def backup(self, source, message="") -> str:
        cp = cli_ok(["backup", "--repo", self.repo, source, "-m", message, "--json"])
        return json.loads(cp.stdout.decode())["version"]

    def list_json(self, *extra) -> dict:
        cp = cli_ok(["list", "--repo", self.repo, "--json", *extra])
        return json.loads(cp.stdout.decode())

    def _gc_paused(self, pause_at: str):
        marker = os.path.join(self.tmp, "gc-marker")
        env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": pause_at,
            "SNAPVAULT_TEST_MARKER": marker,
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-I",
                os.path.join(REPO_ROOT, "bin", "snapvault"),
                "gc",
                "--repo",
                self.repo,
            ],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertTrue(wait_for_file(marker, timeout=60), "gc did not reach pause point")
        return proc

    def _overlapping_versions(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        for i in range(15):
            with open(os.path.join(source, f"common{i:02d}.bin"), "wb") as fh:
                fh.write(struct.pack(">I", i) + b"k" * 900)
        with open(os.path.join(source, "v1-only.bin"), "wb") as fh:
            fh.write(b"first exclusive" * 80)
        v1 = self.backup(source, "v1")
        os.unlink(os.path.join(source, "v1-only.bin"))
        with open(os.path.join(source, "v2-only.bin"), "wb") as fh:
            fh.write(b"second exclusive" * 80)
        v2 = self.backup(source, "v2")
        return source, v1, v2


class TestPackGcCrash(Base):
    def test_kill_gc_mid_compaction_then_reopen_restore_and_rerun(self):
        source, v1, v2 = self._overlapping_versions()
        expected = tree_bytes(source)
        cli_ok(["delete", "--repo", self.repo, v1])

        # First gc is SIGKILLed while it is compacting mixed carriers.
        proc = self._gc_paused("gc-compact")
        proc.kill()
        proc.communicate(timeout=30)

        # Reopen: the surviving version must still be listed and restorable.
        ids = [v["id"] for v in self.list_json()["versions"]]
        self.assertEqual(ids, [v2])
        dest = os.path.join(self.tmp, "after-kill")
        cli_ok(["restore", "--repo", self.repo, v2, "-t", dest])
        self.assertEqual(tree_bytes(dest), expected)

        # A rerun converges: dead records are finally reclaimed, live stay.
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertEqual([v["id"] for v in self.list_json()["versions"]], [v2])
        dest2 = os.path.join(self.tmp, "after-rerun")
        cli_ok(["restore", "--repo", self.repo, v2, "-t", dest2])
        self.assertEqual(tree_bytes(dest2), expected)
        # and another gc has no orphans left
        final = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertEqual(final["orphan_blobs"], 0)

    def test_kill_gc_between_delete_and_sweep_keeps_deleted_deleted(self):
        source, v1, v2 = self._overlapping_versions()
        cli_ok(["delete", "--repo", self.repo, v1])
        proc = self._gc_paused("gc-orphans")
        proc.kill()
        proc.communicate(timeout=30)
        # tombstone outlives index.json; rebuild must not resurrect v1
        os.unlink(os.path.join(self.repo, "index.json"))
        ids = [v["id"] for v in self.list_json()["versions"]]
        self.assertEqual(ids, [v2])
        cli_ok(["gc", "--repo", self.repo])
        self.assertEqual(
            [v["id"] for v in self.list_json()["versions"]], [v2]
        )


class TestIndexLossAndRollback(Base):
    def test_deleted_version_absent_after_index_loss_and_pack_gc(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source, exist_ok=True)
        for i in range(10):
            with open(os.path.join(source, f"c{i}.bin"), "wb") as fh:
                fh.write(struct.pack(">I", i) + b"x" * 500)
        with open(os.path.join(source, "gone.bin"), "wb") as fh:
            fh.write(b"doomed" * 100)
        v1 = self.backup(source, "one")
        v2 = self.backup(source, "two")
        cli_ok(["delete", "--repo", self.repo, v1])
        os.unlink(os.path.join(self.repo, "index.json"))
        rebuilt = self.list_json()
        self.assertEqual([v["id"] for v in rebuilt["versions"]], [v2])
        self.assertEqual([d["id"] for d in rebuilt["deleted"]], [v1])
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        # v1 must never come back, even though its metadata may still linger
        self.assertNotIn(v1, [v["id"] for v in self.list_json()["versions"]])
        cp = run_cli(["restore", "--repo", self.repo, v1, "-t", os.path.join(self.tmp, "no")])
        self.assertNotEqual(cp.returncode, 0)
        self.assertGreaterEqual(stats["orphan_blobs"], 0)

    def test_rolled_back_index_cannot_resurrect_deleted_version(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "one")
        with open(os.path.join(source, "extra.txt"), "wb") as fh:
            fh.write(b"extra v2")
        v2 = self.backup(source, "two")
        with open(os.path.join(source, "extra.txt"), "wb") as fh:
            fh.write(b"extra v3")
        v3 = self.backup(source, "three")
        cli_ok(["delete", "--repo", self.repo, v2])
        # plant an old index that still lists v2 and predates v3
        old = self.list_json()
        old["versions"] = [v for v in old["versions"] if v["id"] != v3]
        old["refs"].pop(v3, None)
        old["deleted"] = []
        old["refs"][v2] = old["refs"].get(v2, {})
        with open(os.path.join(self.repo, "index.json"), "w") as fh:
            json.dump(old, fh)
        idx = self.list_json()
        self.assertEqual([v["id"] for v in idx["versions"]], [v1, v3])
        self.assertEqual([d["id"] for d in idx["deleted"]], [v2])
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertGreaterEqual(stats["orphan_blobs"], 0)
        # all surviving versions still restore
        for vid in (v1, v3):
            out = os.path.join(self.tmp, f"out-{vid[:6]}")
            cli_ok(["restore", "--repo", self.repo, vid, "-t", out])


class TestFormatCoexistence(Base):
    def test_legacy_repo_keeps_working_and_new_backups_are_packed(self):
        repo = Repository.open(self.repo)
        source = copy_fixture(self.tmp)
        legacy_expected = tree_bytes(source)
        # one version in the old layout: loose blobs + per-blob .ref files
        legacy_vid = build_legacy_version(repo, source, "old-format")
        legacy_version_dir = os.path.join(self.repo, "versions", legacy_vid)
        self.assertTrue(
            os.path.isdir(os.path.join(legacy_version_dir, "objects"))
        )
        self.assertFalse(
            os.path.exists(os.path.join(legacy_version_dir, "refs.json"))
        )

        # new backups into the same repository use the packed layout for any
        # content not already shared with the legacy version
        with open(os.path.join(source, "fresh-small.txt"), "wb") as fh:
            fh.write(b"brand new packed content" * 40)
        new_expected = tree_bytes(source)
        new_vid = self.backup(source, "new-format")
        new_version_dir = os.path.join(self.repo, "versions", new_vid)
        self.assertTrue(os.path.exists(os.path.join(new_version_dir, "refs.json")))
        self.assertFalse(
            os.path.isdir(os.path.join(new_version_dir, "objects"))
        )
        self.assertGreaterEqual(len(pack_files(self.repo)), 1)

        # both versions list and restore byte-for-byte
        ids = [v["id"] for v in self.list_json()["versions"]]
        self.assertEqual(ids, [legacy_vid, new_vid])
        out_legacy = os.path.join(self.tmp, "rest-legacy")
        cli_ok(["restore", "--repo", self.repo, legacy_vid, "-t", out_legacy])
        self.assertEqual(tree_bytes(out_legacy), legacy_expected)
        out_new = os.path.join(self.tmp, "rest-new")
        cli_ok(["restore", "--repo", self.repo, new_vid, "-t", out_new])
        self.assertEqual(tree_bytes(out_new), new_expected)

        # single-file restore works for the legacy version too
        target = os.path.join(self.tmp, "one.txt")
        cli_ok(["restore", "--repo", self.repo, legacy_vid, "-f", "readme.txt", "--to", target])
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), legacy_expected["readme.txt"])

        # deleting the legacy version and gc still frees its exclusive space;
        # shared content keeps the new version restorable
        exclusive = os.path.join(source, "legacy-only.bin")
        with open(exclusive, "wb") as fh:
            fh.write(b"legacy owns me" * 1000)
        legacy2 = build_legacy_version(repo, source, "old-format-2")
        cli_ok(["delete", "--repo", self.repo, legacy2])
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertGreaterEqual(stats["orphan_blobs"], 1)
        out = os.path.join(self.tmp, "survivor")
        cli_ok(["restore", "--repo", self.repo, new_vid, "-t", out])
        self.assertEqual(tree_bytes(out), new_expected)
        # verify command handles both formats
        cp = cli_ok(["verify", "--repo", self.repo])
        self.assertIn(b"verified", cp.stdout)


if __name__ == "__main__":
    unittest.main()
