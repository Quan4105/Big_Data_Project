import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from adaptive_recommender.common import provenance


def _git(repo: Path, *args: str) -> bytes:
    return subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid",
         "-c", "core.autocrlf=false", *args],
        cwd=repo, capture_output=True, check=True,
    ).stdout


def _git_available() -> bool:
    try:
        subprocess.run(["git", "--version"], capture_output=True, check=True)
        return True
    except (OSError, subprocess.SubprocessError):
        return False


@unittest.skipUnless(_git_available(), "git not available")
class TempRepoProvenanceTests(unittest.TestCase):
    """Behaviour on an isolated temporary git repository."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self._tmp.name)
        _git(self.repo, "init", "-q")
        # Same line-ending behaviour for the module under test and for the expected values.
        _git(self.repo, "config", "core.autocrlf", "false")
        (self.repo / ".gitignore").write_text("ignored/\n")
        (self.repo / "tracked.txt").write_text("v1\n")
        _git(self.repo, "add", ".gitignore", "tracked.txt")
        _git(self.repo, "commit", "-q", "-m", "init")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_clean_repo(self) -> None:
        prov = provenance.collect_provenance(self.repo)
        self.assertEqual(len(prov["git_head"]), 40)
        self.assertIs(prov["worktree_dirty"], False)
        self.assertEqual(prov["untracked_count"], 0)
        self.assertEqual(prov["worktree_diff_sha256"], hashlib.sha256(b"").hexdigest())

    def test_untracked_file_create_and_modify_change_hash(self) -> None:
        clean = provenance.worktree_diff_sha256(self.repo)

        new_file = self.repo / "src" / "new_module.py"
        new_file.parent.mkdir()
        new_file.write_text("x = 1\n")
        created = provenance.worktree_diff_sha256(self.repo)
        self.assertNotEqual(created, clean)
        self.assertEqual(provenance.collect_provenance(self.repo)["untracked_count"], 1)

        new_file.write_text("x = 2\n")
        modified = provenance.worktree_diff_sha256(self.repo)
        self.assertNotEqual(modified, created)

        new_file.write_text("x = 1\n")
        self.assertEqual(provenance.worktree_diff_sha256(self.repo), created, "hash must be deterministic")

    def test_result_does_not_depend_on_subdirectory(self) -> None:
        # REVIEW-P0-2 N1: untracked files outside the caller's cwd must still count.
        (self.repo / "a").mkdir()
        (self.repo / "b").mkdir()
        (self.repo / "a" / "one.py").write_text("1\n")
        (self.repo / "b" / "two.py").write_text("2\n")
        from_root = provenance.collect_provenance(self.repo)
        from_sub = provenance.collect_provenance(self.repo / "a")
        self.assertEqual(from_root["untracked_count"], 2)
        self.assertEqual(from_sub, from_root)

    def test_ignored_files_do_not_change_hash(self) -> None:
        before = provenance.worktree_diff_sha256(self.repo)
        (self.repo / "ignored").mkdir()
        (self.repo / "ignored" / "big.bin").write_bytes(b"\0" * 10)
        self.assertEqual(provenance.worktree_diff_sha256(self.repo), before)
        self.assertEqual(provenance.collect_provenance(self.repo)["untracked_count"], 0)

    def test_tracked_change_changes_hash(self) -> None:
        before = provenance.worktree_diff_sha256(self.repo)
        (self.repo / "tracked.txt").write_text("v2\n")
        self.assertNotEqual(provenance.worktree_diff_sha256(self.repo), before)
        self.assertIs(provenance.worktree_dirty(self.repo), True)

    def test_hash_matches_documented_formula(self) -> None:
        (self.repo / "tracked.txt").write_text("v2\n")
        (self.repo / "b.txt").write_text("b\n")
        (self.repo / "a.txt").write_text("a\n")
        expected = hashlib.sha256(_git(self.repo, "diff", "HEAD", "--binary", "--no-color", "--no-ext-diff"))
        for path in ("a.txt", "b.txt"):  # sorted
            sha = _git(self.repo, "hash-object", path).decode().strip()
            expected.update(path.encode() + b"\0" + sha.encode())
        self.assertEqual(provenance.worktree_diff_sha256(self.repo), expected.hexdigest())


class ProvenanceFallbackTests(unittest.TestCase):
    def test_git_missing_returns_unknown(self) -> None:
        with mock.patch.object(provenance.subprocess, "run", side_effect=FileNotFoundError("git")):
            prov = provenance.collect_provenance()
        self.assertEqual(prov, {
            "git_head": "unknown",
            "worktree_dirty": "unknown",
            "worktree_diff_sha256": "unknown",
            "untracked_count": "unknown",
        })

    def test_not_a_repository_returns_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            prov = provenance.collect_provenance(cwd=tmp)
        self.assertEqual(prov["git_head"], "unknown")
        self.assertEqual(prov["worktree_dirty"], "unknown")
        self.assertEqual(prov["worktree_diff_sha256"], "unknown")
        self.assertEqual(prov["untracked_count"], "unknown")


if __name__ == "__main__":
    unittest.main()
