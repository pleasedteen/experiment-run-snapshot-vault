"""Core behaviour: backup, listing, full/single restore, dedup, delete+gc."""
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (
    cli_ok,
    copy_fixture,
    dir_size,
    loose_blob_files,
    object_store_files,
    pack_files,
    run_cli,
    tree_bytes,
)


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="snapvault-test-")
        self.tmp = self._tmp.name
        self.repo = os.path.join(self.tmp, "repo")
        cli_ok(["init", self.repo])

    def tearDown(self):
        self._tmp.cleanup()

    def backup(self, source, message="") -> str:
        cp = cli_ok(["backup", "--repo", self.repo, source, "-m", message, "--json"])
        return json.loads(cp.stdout.decode())["version"]

    def versions(self) -> list[dict]:
        cp = cli_ok(["list", "--repo", self.repo, "--json"])
        return json.loads(cp.stdout.decode())["versions"]


class TestBackupAndRestore(Base):
    def test_source_untouched_and_roundtrip_exact(self):
        source = copy_fixture(self.tmp)
        before = tree_bytes(source)
        cli_ok(["backup", "--repo", self.repo, source, "-m", "round-one"])
        self.assertEqual(tree_bytes(source), before, "source directory must not change")

        dest = os.path.join(self.tmp, "restored")
        cp = cli_ok(["restore", "--repo", self.repo, "current", "-t", dest])
        self.assertIn(b"restored", cp.stdout)
        self.assertEqual(tree_bytes(dest), before)

    def test_list_show_and_current(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "first")
        v2 = self.backup(source, "second")
        versions = self.versions()
        self.assertEqual([v["id"] for v in versions], [v1, v2])
        self.assertEqual(versions[-1]["message"], "second")
        cp = cli_ok(["show", "--repo", self.repo, v1, "--json"])
        doc = json.loads(cp.stdout.decode())
        paths = {f["path"] for f in doc["files"]}
        self.assertIn("nested/deeper/raw.bin", paths)
        self.assertIn("unicode_éè.txt", paths)
        self.assertEqual(len(paths), 7)

    def test_versions_isolated(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        with open(os.path.join(source, "data.txt"), "wb") as fh:
            fh.write(b"version one")
        v1 = self.backup(source, "one")
        with open(os.path.join(source, "data.txt"), "wb") as fh:
            fh.write(b"version two")
        v2 = self.backup(source, "two")
        out1 = os.path.join(self.tmp, "o1")
        out2 = os.path.join(self.tmp, "o2")
        cli_ok(["restore", "--repo", self.repo, v1, "-t", out1])
        cli_ok(["restore", "--repo", self.repo, v2, "-t", out2])
        self.assertEqual(tree_bytes(out1)["data.txt"], b"version one")
        self.assertEqual(tree_bytes(out2)["data.txt"], b"version two")

    def test_restore_single_file_only(self):
        source = copy_fixture(self.tmp)
        vid = self.backup(source)
        dest = os.path.join(self.tmp, "one")
        cli_ok(["restore", "--repo", self.repo, vid, "-f", "nested/deeper/raw.bin", "-t", dest])
        files = tree_bytes(dest)
        self.assertEqual(list(files), ["nested/deeper/raw.bin"])
        self.assertEqual(
            files["nested/deeper/raw.bin"],
            tree_bytes(source)["nested/deeper/raw.bin"],
        )

    def test_restore_single_file_to_explicit_path(self):
        source = copy_fixture(self.tmp)
        vid = self.backup(source)
        target = os.path.join(self.tmp, "elsewhere", "copy.txt")
        cli_ok(["restore", "--repo", self.repo, vid, "-f", "readme.txt", "--to", target])
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), tree_bytes(source)["readme.txt"])

    def test_missing_file_reports_error(self):
        source = copy_fixture(self.tmp)
        vid = self.backup(source)
        cp = run_cli(
            ["restore", "--repo", self.repo, vid, "-f", "nope.txt", "-t", os.path.join(self.tmp, "x")]
        )
        self.assertNotEqual(cp.returncode, 0)
        self.assertIn(b"no file", cp.stderr)


class TestDeduplicationAndGC(Base):
    def test_cross_path_and_cross_version_dedup(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(os.path.join(source, "a"))
        os.makedirs(os.path.join(source, "b"))
        payload = b"same bytes everywhere" * 100
        for rel in ("a/one.bin", "b/two.bin", "b/three.bin"):
            with open(os.path.join(source, rel), "wb") as fh:
                fh.write(payload)
        self.backup(source, "v1")
        self.backup(source, "v2")  # identical content again
        # Identical content is stored once, whether loose or inside a carrier.
        stored = set()
        for path in loose_blob_files(self.repo):
            stored.add(os.path.basename(path))
        for path in pack_files(self.repo):
            import json

            with open(path + ".idx", "rb") as fh:
                for e in json.loads(fh.read())["entries"]:
                    stored.add(e["sha256"])
        self.assertEqual(len(stored), 1, "identical content must be stored once")
        cp = cli_ok(["backup", "--repo", self.repo, source, "-m", "v3", "--json"])
        doc = json.loads(cp.stdout.decode())
        self.assertEqual(doc["blobs"], 1)
        self.assertGreater(doc["deduplicated_bytes"], 0)

    def test_delete_then_gc_actually_frees_space(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        big = os.urandom(200_000)
        with open(os.path.join(source, "big.bin"), "wb") as fh:
            fh.write(big)
        v1 = self.backup(source, "big")
        other = os.path.join(self.tmp, "src2")
        os.makedirs(other)
        with open(os.path.join(other, "only.txt"), "wb") as fh:
            fh.write(b"small")
        v2 = self.backup(other, "small")

        def content_size() -> int:
            return dir_size(os.path.join(self.repo, "objects")) + dir_size(
                os.path.join(self.repo, "packs")
            )

        stored_before = object_store_files(self.repo)
        self.assertEqual(len(stored_before) >= 1, True)
        size_before = content_size()

        cli_ok(["delete", "--repo", self.repo, v1])
        self.assertEqual([v["id"] for v in self.versions()], [v2])
        cp = cli_ok(["gc", "--repo", self.repo, "--json"])
        stats = json.loads(cp.stdout.decode())
        self.assertEqual(stats["orphan_blobs"], 1)
        self.assertGreaterEqual(stats["orphan_bytes"], 200_000)
        self.assertLess(content_size(), size_before)
        # the big content is physically gone from every carrier
        import tests.support as support

        self.assertNotIn(big, support.blob_contents(self.repo))
        # deleted version must not come back and remain unrestorable
        cp = run_cli(["restore", "--repo", self.repo, v1, "-t", os.path.join(self.tmp, "gone")])
        self.assertNotEqual(cp.returncode, 0)

    def test_deleted_version_survives_index_loss(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "one")
        # give the second version exclusive content so v1 also owns a blob
        with open(os.path.join(source, "exclusive.txt"), "wb") as fh:
            fh.write(b"only in v2")
        v2 = self.backup(source, "two")
        cli_ok(["delete", "--repo", self.repo, v1])
        os.unlink(os.path.join(self.repo, "index.json"))
        versions = self.versions()
        self.assertEqual([v["id"] for v in versions], [v2])
        cp = cli_ok(["list", "--repo", self.repo, "--json", "--deleted"])
        doc = json.loads(cp.stdout.decode())
        self.assertEqual([d["id"] for d in doc["deleted"]], [v1])
        # v1's shared blobs are still referenced by v2, so nothing is orphaned,
        # but gc must not resurrect v1 from its leftover directory metadata
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertEqual(stats["orphan_blobs"], 0)
        self.assertNotIn(v1, [v["id"] for v in self.versions()])


if __name__ == "__main__":
    unittest.main()
