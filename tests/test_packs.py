"""Packed-carrier behaviour: inode budget, restore bytes, compaction, mixing.

These cover the small-file archiving requirements: many small files share a
few carriers instead of one inode per blob, single-file restore reads only the
selected record, and garbage collection reclaims space even when dead and live
records share a carrier.
"""
import json
import os
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (
    cli_ok,
    corrupt_logical_blob,
    loose_blob_files,
    object_store_files,
    pack_files,
    repo_entries,
    run_cli,
    tree_bytes,
)


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="snapvault-pack-")
        self.tmp = self._tmp.name
        self.repo = os.path.join(self.tmp, "repo")
        cli_ok(["init", self.repo])

    def tearDown(self):
        self._tmp.cleanup()

    def backup(self, source, message="") -> str:
        cp = cli_ok(["backup", "--repo", self.repo, source, "-m", message, "--json"])
        return json.loads(cp.stdout.decode())["version"]

    def make_source(self, n: int, size: int = 1024, prefix: str = "f") -> str:
        """A local fixture of *n* distinct files, each exactly *size* bytes."""
        source = os.path.join(self.tmp, f"src-{prefix}")
        os.makedirs(source, exist_ok=True)
        for i in range(n):
            payload = struct.pack(">I", i) + bytes([i & 0xFF]) * (size - 4)
            assert len(payload) == size
            with open(os.path.join(source, f"{prefix}{i:04d}.bin"), "wb") as fh:
                fh.write(payload)
        return source


class TestInodeBudget(Base):
    def test_200_distinct_1kib_files_use_at_most_40_entries(self):
        source = self.make_source(200, 1024)
        self.backup(source, "bulk")
        files = []
        for base, _d, names in os.walk(self.repo):
            files.extend(os.path.join(base, n) for n in names)
        dirs = []
        for base, names, _f in os.walk(self.repo):
            dirs.extend(os.path.join(base, n) for n in names)
        total = repo_entries(self.repo)
        self.assertLessEqual(
            total,
            40,
            f"expected <=40 files+directories for 200 small files, got {total}",
        )
        # The whole point: a handful of carriers instead of 200 loose blobs.
        self.assertGreaterEqual(len(pack_files(self.repo)), 1)
        self.assertLessEqual(len(pack_files(self.repo)), 2)
        self.assertEqual(loose_blob_files(self.repo), [])

    def test_every_restored_byte_matches_the_fixture(self):
        source = self.make_source(200, 1024)
        expected = tree_bytes(source)
        vid = self.backup(source)
        dest = os.path.join(self.tmp, "out")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertEqual(tree_bytes(dest), expected)
        # and one file at a time, byte for byte
        pick = os.path.join(self.tmp, "pick.bin")
        cli_ok(["restore", "--repo", self.repo, vid, "-f", "f0137.bin", "--to", pick])
        with open(pick, "rb") as fh:
            self.assertEqual(fh.read(), expected["f0137.bin"])

    def test_second_backup_of_same_content_adds_no_carriers(self):
        source = self.make_source(200, 1024)
        self.backup(source, "one")
        carriers_after_first = set(pack_files(self.repo))
        entries_after_first = repo_entries(self.repo)
        self.backup(source, "two")  # identical content: fully deduplicated
        self.assertEqual(set(pack_files(self.repo)), carriers_after_first)
        # only a new version directory (manifest, refs, commit) is added
        second_entries = repo_entries(self.repo)
        self.assertLessEqual(second_entries - entries_after_first, 4)

    def test_large_file_stays_loose(self):
        source = os.path.join(self.tmp, "big-src")
        os.makedirs(source)
        with open(os.path.join(source, "huge.bin"), "wb") as fh:
            fh.write(os.urandom(2 * 1024 * 1024))
        with open(os.path.join(source, "tiny.txt"), "wb") as fh:
            fh.write(b"tiny")
        vid = self.backup(source)
        self.assertEqual(len(loose_blob_files(self.repo)), 1)
        self.assertEqual(len(pack_files(self.repo)), 1)
        dest = os.path.join(self.tmp, "out")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertEqual(tree_bytes(dest), tree_bytes(source))


class TestMixedCarrierGC(Base):
    def _two_overlapping_versions(self):
        """v1 and v2 share most content; each also has an exclusive file."""
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        for i in range(20):
            with open(os.path.join(source, f"common{i:02d}.bin"), "wb") as fh:
                fh.write(struct.pack(">I", i) + b"c" * 900)
        with open(os.path.join(source, "only-v1.bin"), "wb") as fh:
            fh.write(b"v1 exclusive" * 100)
        v1 = self.backup(source, "v1")
        os.unlink(os.path.join(source, "only-v1.bin"))
        with open(os.path.join(source, "only-v2.bin"), "wb") as fh:
            fh.write(b"v2 exclusive" * 100)
        v2 = self.backup(source, "v2")
        return source, v1, v2

    def test_gc_compacts_carrier_with_mixed_live_and_dead_records(self):
        _source, v1, v2 = self._two_overlapping_versions()
        # v1's pack holds common records (still live via v2) and its exclusive
        # record (dead after the delete) side by side: a genuinely mixed carrier.
        cli_ok(["delete", "--repo", self.repo, v1])
        before = repo_entries(self.repo)
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertGreaterEqual(stats["orphan_blobs"], 1)
        self.assertGreater(stats["orphan_bytes"], 0)
        self.assertGreaterEqual(
            stats["packs_compacted"] + stats["packs_removed"], 1
        )
        self.assertLessEqual(repo_entries(self.repo), before)
        # surviving version still restores byte-for-byte
        dest = os.path.join(self.tmp, "kept")
        cli_ok(["restore", "--repo", self.repo, v2, "-t", dest])
        got = tree_bytes(dest)
        self.assertIn("only-v2.bin", got)
        self.assertNotIn("only-v1.bin", got)
        self.assertEqual(len(got), 21)
        # a second gc has nothing left to do: convergence
        again = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertEqual(again["orphan_blobs"], 0)
        self.assertEqual(again["packs_compacted"], 0)

    def test_dry_run_reports_but_does_not_collect(self):
        _source, v1, v2 = self._two_overlapping_versions()
        cli_ok(["delete", "--repo", self.repo, v1])
        snapshot = sorted(object_store_files(self.repo))
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--dry-run", "--json"]).stdout.decode()
        )
        self.assertGreater(stats["orphan_blobs"], 0)
        self.assertTrue(stats["dry_run"])
        self.assertEqual(sorted(object_store_files(self.repo)), snapshot)


class TestCarrierIntegrity(Base):
    def test_gc_refuses_while_a_carrier_is_damaged(self):
        source = self.make_source(12, 700)
        self.backup(source)
        # damage one packed record
        corrupt_logical_blob(self.repo, tree_bytes(source)["f0005.bin"])
        cp = run_cli(["gc", "--repo", self.repo, "--json"])
        self.assertEqual(cp.returncode, 1)
        stats = json.loads(cp.stdout.decode())
        self.assertTrue(stats["aborted"])
        self.assertTrue(any("damaged" in p or "corrupt pack" in p for p in stats["problems"]))
        # the carrier is still physically present
        self.assertEqual(len(pack_files(self.repo)), 1)
        # --force overrides the safety refusal
        forced_cp = run_cli(["gc", "--repo", self.repo, "--force", "--json"])
        forced = json.loads(forced_cp.stdout.decode())
        self.assertFalse(forced["aborted"])

    def test_index_rebuilt_from_carrier_when_idx_lost(self):
        source = self.make_source(15, 800)
        vid = self.backup(source)
        idx_files = []
        for base, _d, names in os.walk(os.path.join(self.repo, "packs")):
            idx_files.extend(os.path.join(base, n) for n in names if n.endswith(".idx"))
        self.assertTrue(idx_files)
        for path in idx_files:
            os.unlink(path)
        # list/restore transparently rebuild the derived index from the carrier
        dest = os.path.join(self.tmp, "out")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertEqual(tree_bytes(dest), tree_bytes(source))
        rebuilt = [
            os.path.join(base, n)
            for base, _d, names in os.walk(os.path.join(self.repo, "packs"))
            for n in names
            if n.endswith(".idx")
        ]
        self.assertEqual(sorted(rebuilt), sorted(idx_files))

    def test_corrupt_idx_is_replaced_by_carrier_scan(self):
        source = self.make_source(8, 600)
        vid = self.backup(source)
        idx = glob_idx(self.repo)
        with open(idx, "wb") as fh:
            fh.write(b"{broken")
        dest = os.path.join(self.tmp, "out")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertEqual(tree_bytes(dest), tree_bytes(source))

    def test_gc_removes_orphan_index_and_temp_carrier(self):
        source = self.make_source(6, 500)
        self.backup(source)
        idx = glob_idx(self.repo)
        # orphan index: carrier renamed away but index left behind
        pack = idx[:-4]
        os.rename(pack, pack + ".gone")
        # a crashed writer's temp carrier at the packs root
        packs_root = os.path.join(self.repo, "packs")
        with open(os.path.join(packs_root, ".tmp-deadbeef"), "wb") as fh:
            fh.write(b"leftover")
        cli_ok(["gc", "--repo", self.repo])
        self.assertFalse(os.path.exists(idx))
        self.assertFalse(os.path.exists(os.path.join(packs_root, ".tmp-deadbeef")))


def glob_idx(repo: str) -> str:
    for base, _d, names in os.walk(os.path.join(repo, "packs")):
        for n in names:
            if n.endswith(".idx"):
                return os.path.join(base, n)
    raise AssertionError("no pack index found")


if __name__ == "__main__":
    unittest.main()
