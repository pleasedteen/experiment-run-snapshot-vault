"""Index reconstruction, corruption reporting, and crash/restart safety."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.support import (
    REPO_ROOT,
    blob_contents,
    cli_ok,
    copy_fixture,
    object_store_files,
    read_file,
    run_cli,
    tree_bytes,
    wait_for_file,
    wait_for_condition,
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

    def list_json(self, *extra) -> dict:
        cp = cli_ok(["list", "--repo", self.repo, "--json", *extra])
        return json.loads(cp.stdout.decode())

    def refs_of(self, version_id: str) -> dict:
        idx = self.list_json()
        return idx["refs"][version_id]


class TestIndexRebuild(Base):
    def _three_versions(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "one")
        with open(os.path.join(source, "extra.txt"), "wb") as fh:
            fh.write(b"extra v2")
        v2 = self.backup(source, "two")
        with open(os.path.join(source, "extra.txt"), "wb") as fh:
            fh.write(b"extra v3")
        v3 = self.backup(source, "three")
        return source, [v1, v2, v3]

    def test_missing_index_is_rebuilt_from_metadata(self):
        source, vs = self._three_versions()
        idx_before = self.list_json()
        os.unlink(os.path.join(self.repo, "index.json"))
        idx_after = self.list_json()
        self.assertEqual([v["id"] for v in idx_after["versions"]], vs)
        self.assertEqual(idx_after["refs"], idx_before["refs"])
        self.assertEqual(idx_after["head"], vs[-1])

    def test_corrupt_index_is_rebuilt(self):
        source, vs = self._three_versions()
        idx_before = self.list_json()
        with open(os.path.join(self.repo, "index.json"), "wb") as fh:
            fh.write(b"{not json at all")
        idx_after = self.list_json()
        self.assertEqual([v["id"] for v in idx_after["versions"]], vs)
        self.assertEqual(idx_after["refs"], idx_before["refs"])

    def test_ref_files_lost_refs_recovered_from_manifest(self):
        source, vs = self._three_versions()
        idx_before = self.list_json()
        for version in vs:
            objects = os.path.join(self.repo, "versions", version, "objects")
            shutil.rmtree(objects)
        idx_after = self.list_json()
        self.assertEqual([v["id"] for v in idx_after["versions"]], vs)
        self.assertEqual(idx_after["refs"], idx_before["refs"])

    def test_rolled_back_index_copy_does_not_hide_or_resurrect(self):
        source, vs = self._three_versions()
        # delete the middle version, then restore an OLD index copy that still
        # lists it as live and does not know about v3
        cli_ok(["delete", "--repo", self.repo, vs[1]])
        old = self.list_json()
        old["versions"] = [v for v in old["versions"] if v["id"] != vs[2]]
        old["refs"].pop(vs[2], None)
        old["deleted"] = []
        old["refs"][vs[1]] = old["refs"].get(vs[1], {})
        with open(os.path.join(self.repo, "index.json"), "w") as fh:
            json.dump(old, fh)
        idx = self.list_json()
        self.assertEqual([v["id"] for v in idx["versions"]], [vs[0], vs[2]])
        self.assertEqual([d["id"] for d in idx["deleted"]], [vs[1]])
        # and its exclusive blob is still collectible
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"]).stdout.decode()
        )
        self.assertGreater(stats["orphan_blobs"], 0)

    def test_reindex_command(self):
        source, vs = self._three_versions()
        cp = cli_ok(["reindex", "--repo", self.repo])
        self.assertIn(b"3 version", cp.stdout)


class TestCorruption(Base):
    def _corrupt_blob(self, content_needle: bytes):
        for path in object_store_files(self.repo):
            if read_file(path) == content_needle:
                os.chmod(path, 0o644)
                with open(path, "wb") as out:
                    out.write(b"XXXX" + content_needle[4:])
                return path
        raise AssertionError("blob not found")

    def test_full_restore_refuses_and_reports_version_and_file(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        with open(os.path.join(source, "good.txt"), "wb") as fh:
            fh.write(b"good content")
        with open(os.path.join(source, "bad.txt"), "wb") as fh:
            fh.write(b"bad content that will be corrupted")
        vid = self.backup(source)
        self._corrupt_blob(b"bad content that will be corrupted")
        dest = os.path.join(self.tmp, "out")
        cp = run_cli(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertNotEqual(cp.returncode, 0)
        err = cp.stderr.decode()
        self.assertIn(vid, err)
        self.assertIn("bad.txt", err)
        self.assertFalse(os.path.exists(dest), "destination must stay untouched")

    def test_destination_left_unchanged_on_corruption(self):
        source = os.path.join(self.tmp, "src")
        os.makedirs(source)
        with open(os.path.join(source, "a.txt"), "wb") as fh:
            fh.write(b"original payload")
        vid = self.backup(source)
        dest = os.path.join(self.tmp, "out")
        os.makedirs(dest)
        with open(os.path.join(dest, "a.txt"), "wb") as fh:
            fh.write(b"pre-existing")
        self._corrupt_blob(b"original payload")
        cp = run_cli(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertNotEqual(cp.returncode, 0)
        with open(os.path.join(dest, "a.txt"), "rb") as fh:
            self.assertEqual(fh.read(), b"pre-existing")

    def test_unaffected_file_restorable_despite_corruption_elsewhere(self):
        source = copy_fixture(self.tmp)
        vid = self.backup(source)
        self._corrupt_blob(tree_bytes(source)["readme.txt"])
        dest = os.path.join(self.tmp, "single")
        cli_ok(["restore", "--repo", self.repo, vid, "-f", "notes.txt", "-t", dest])
        self.assertEqual(tree_bytes(dest)["notes.txt"], b"see readme.txt\n")
        # full restore of the same version still fails
        cp = run_cli(["restore", "--repo", self.repo, vid, "-t", os.path.join(self.tmp, "full")])
        self.assertNotEqual(cp.returncode, 0)

    def test_single_file_restore_only_reads_its_own_blob(self):
        """Other blobs may be missing; a single-file restore only reads its own."""
        source = copy_fixture(self.tmp)
        vid = self.backup(source)
        refs = self.list_json()["refs"][vid]
        readme_sha = next(sha for sha, paths in refs.items() if "readme.txt" in paths)
        for path in object_store_files(self.repo):
            if os.path.basename(path) != readme_sha:
                os.unlink(path)
        dest = os.path.join(self.tmp, "one")
        cli_ok(["restore", "--repo", self.repo, vid, "-f", "readme.txt", "-t", dest])
        self.assertEqual(
            tree_bytes(dest)["readme.txt"], tree_bytes(source)["readme.txt"]
        )


class TestCrashSafety(Base):
    def _paused_backup(self, source, pause_at):
        marker = os.path.join(self.tmp, "paused-flag")
        env = {
            "SNAPVAULT_TEST_PAUSE_AT": pause_at,
            "SNAPVAULT_TEST_MARKER": marker,
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-I",
                os.path.join(REPO_ROOT, "bin", "snapvault"),
                "backup",
                "--repo",
                self.repo,
                source,
                "-m",
                "paused",
            ],
            cwd=REPO_ROOT,
            env={**os.environ, **env},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertTrue(wait_for_file(marker, timeout=60), "backup did not pause")
        return proc

    def test_killed_backup_leaves_no_visible_version(self):
        source = copy_fixture(self.tmp)
        proc = self._paused_backup(source, "after-file:2")
        proc.kill()
        proc.communicate(timeout=30)  # reap and close pipes
        self.assertEqual(self.list_json()["versions"], [])
        # a later gc cleans the staging of the dead backup
        cli_ok(["gc", "--repo", self.repo])
        self.assertEqual(self.list_json()["versions"], [])

    def test_paused_backup_does_not_block_gc_and_resumes(self):
        source = copy_fixture(self.tmp)
        proc = self._paused_backup(source, "after-file:3")
        # gc runs in another process while the backup is suspended
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"], timeout=30).stdout.decode()
        )
        self.assertGreaterEqual(stats["pinned_blobs"], 1)
        os.kill(proc.pid, 18)  # SIGCONT
        out, err = proc.communicate(timeout=60)
        self.assertEqual(proc.returncode, 0, err.decode())
        idx = self.list_json()
        self.assertEqual(len(idx["versions"]), 1)
        dest = os.path.join(self.tmp, "res")
        cli_ok(["restore", "--repo", self.repo, "current", "-t", dest])
        self.assertEqual(tree_bytes(dest), tree_bytes(source))

    def test_gc_frees_unrelated_blob_while_backup_paused(self):
        source = os.path.join(self.tmp, "old")
        os.makedirs(source)
        with open(os.path.join(source, "old.bin"), "wb") as fh:
            fh.write(b"old payload" * 1000)
        old_vid = self.backup(source, "old")
        cli_ok(["delete", "--repo", self.repo, old_vid])
        self.assertIn(b"old payload" * 1000, blob_contents(self.repo))
        new_source = os.path.join(self.tmp, "new")
        os.makedirs(new_source)
        for i in range(5):
            with open(os.path.join(new_source, f"n{i}.bin"), "wb") as fh:
                fh.write(bytes([i]) * 50_000)
        proc = self._paused_backup(new_source, "after-file:2")
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"], timeout=30).stdout.decode()
        )
        self.assertGreaterEqual(stats["orphan_blobs"], 1)
        self.assertNotIn(b"old payload" * 1000, blob_contents(self.repo))
        os.kill(proc.pid, 18)
        proc.communicate(timeout=60)
        self.assertEqual(proc.returncode, 0)
        dest = os.path.join(self.tmp, "res")
        cli_ok(["restore", "--repo", self.repo, "current", "-t", dest])
        self.assertEqual(tree_bytes(dest), tree_bytes(new_source))

    def test_killed_gc_is_restartable(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "keep")
        expected = tree_bytes(source)
        with open(os.path.join(source, "tmp.txt"), "wb") as fh:
            fh.write(b"to delete")
        v2 = self.backup(source, "drop")
        cli_ok(["delete", "--repo", self.repo, v2])
        # kill gc mid-flight by pausing it after it started removing
        marker = os.path.join(self.tmp, "gc-marker")
        env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": "gc-orphans",
            "SNAPVAULT_TEST_MARKER": marker,
        }
        proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(REPO_ROOT, "bin", "snapvault"),
             "gc", "--repo", self.repo],
            cwd=REPO_ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.assertTrue(wait_for_file(marker, timeout=60))
        proc.kill()
        proc.communicate(timeout=30)  # reap and close pipes
        # repo still consistent; gc can run again and finish the job
        self.assertEqual([v["id"] for v in self.list_json()["versions"]], [v1])
        cli_ok(["gc", "--repo", self.repo])
        dest = os.path.join(self.tmp, "res")
        cli_ok(["restore", "--repo", self.repo, v1, "-t", dest])
        self.assertEqual(tree_bytes(dest), expected)

    def test_killed_after_commit_keeps_version_durable(self):
        source = copy_fixture(self.tmp)
        expected = tree_bytes(source)
        proc = self._paused_backup(source, "after-commit")
        proc.kill()
        proc.communicate(timeout=30)
        # commit.json was published, so the confirmed version survives reopen
        idx = self.list_json()
        self.assertEqual(len(idx["versions"]), 1)
        vid = idx["versions"][0]["id"]
        dest = os.path.join(self.tmp, "res")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest])
        self.assertEqual(tree_bytes(dest), expected)
        # and gc must not collect the referenced blobs
        cli_ok(["gc", "--repo", self.repo])
        dest2 = os.path.join(self.tmp, "res2")
        cli_ok(["restore", "--repo", self.repo, vid, "-t", dest2])
        self.assertEqual(tree_bytes(dest2), expected)

    def test_killed_before_commit_is_invisible_then_collectable(self):
        source = copy_fixture(self.tmp)
        proc = self._paused_backup(source, "after-manifest")
        proc.kill()
        proc.communicate(timeout=30)  # reap and close pipes
        self.assertEqual(self.list_json()["versions"], [])
        # staged blobs of the dead backup are collectable immediately
        stats = json.loads(
            cli_ok(["gc", "--repo", self.repo, "--json"], timeout=30).stdout.decode()
        )
        self.assertGreater(stats["orphan_blobs"], 0)
        self.assertEqual(object_store_files(self.repo), [])

    def test_killed_delete_keeps_confirmed_change(self):
        source = copy_fixture(self.tmp)
        v1 = self.backup(source, "keep")
        with open(os.path.join(source, "d.txt"), "wb") as fh:
            fh.write(b"dropped")
        v2 = self.backup(source, "drop")
        marker = os.path.join(self.tmp, "del-marker")
        env = {
            **os.environ,
            "SNAPVAULT_TEST_PAUSE_AT": "after-tombstone",
            "SNAPVAULT_TEST_MARKER": marker,
        }
        proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(REPO_ROOT, "bin", "snapvault"),
             "delete", "--repo", self.repo, v2],
            cwd=REPO_ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.assertTrue(wait_for_file(marker, timeout=60))
        proc.kill()
        proc.communicate(timeout=30)  # reap and close pipes
        # deletion was already durable before the crash
        self.assertEqual([v["id"] for v in self.list_json()["versions"]], [v1])
        cli_ok(["gc", "--repo", self.repo])
        self.assertNotIn(v2, [v["id"] for v in self.list_json()["versions"]])


if __name__ == "__main__":
    unittest.main()
