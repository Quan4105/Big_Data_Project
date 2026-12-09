"""Source provenance for evidence and manifests (Plan 2, rule R4).

The project does not commit until the end (decision D-19), so evidence cannot cite a
clean commit. Every evidence file therefore records the current HEAD plus a fingerprint
of the uncommitted work. Because most new code stays *untracked* until the final
commit, the fingerprint covers both tracked changes (``git diff HEAD --binary``) and
the content of every untracked, non-ignored file. All helpers degrade to
``"unknown"`` when git is missing or the directory is not a repository; they never raise.

Every git call runs from the repository top level (resolved from ``cwd``), so the result
does not depend on which subdirectory the caller runs from (REVIEW-P0-2 N1).
"""

from __future__ import annotations

import hashlib
import subprocess
from pathlib import Path
from typing import Any

UNKNOWN = "unknown"


def _run_git(args: list[str], cwd: str | Path | None = None, stdin: bytes | None = None) -> bytes | None:
    try:
        completed = subprocess.run(
            ["git", *args],
            cwd=str(cwd) if cwd is not None else None,
            input=stdin,
            capture_output=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return completed.stdout


def _toplevel(cwd: str | Path | None) -> str | None:
    out = _run_git(["rev-parse", "--show-toplevel"], cwd)
    if out is None:
        return None
    return out.decode("utf-8", errors="replace").strip() or None


def git_head(cwd: str | Path | None = None) -> str:
    """Return the full HEAD commit sha, or ``"unknown"``."""
    root = _toplevel(cwd)
    out = _run_git(["rev-parse", "HEAD"], root) if root else None
    if out is None:
        return UNKNOWN
    sha = out.decode("utf-8", errors="replace").strip()
    return sha or UNKNOWN


def worktree_dirty(cwd: str | Path | None = None) -> bool | str:
    """Return True if tracked or untracked changes exist, False if clean, ``"unknown"`` on error."""
    root = _toplevel(cwd)
    out = _run_git(["status", "--porcelain"], root) if root else None
    if out is None:
        return UNKNOWN
    return bool(out.strip())


def untracked_files(cwd: str | Path | None = None) -> list[str] | None:
    """Return sorted untracked, non-ignored paths (repo-relative, ``/`` separators), or None on error."""
    root = _toplevel(cwd)
    out = _run_git(["ls-files", "--others", "--exclude-standard", "-z"], root) if root else None
    if out is None:
        return None
    return sorted(p for p in out.decode("utf-8", errors="surrogateescape").split("\0") if p)


def _hash_objects(paths: list[str], root: str) -> list[str] | None:
    if not paths:
        return []
    stdin = ("\n".join(paths) + "\n").encode("utf-8", errors="surrogateescape")
    out = _run_git(["hash-object", "--stdin-paths"], root, stdin=stdin)
    if out is None:
        return None
    shas = out.decode("utf-8", errors="replace").split()
    return shas if len(shas) == len(paths) else None


def worktree_diff_sha256(cwd: str | Path | None = None) -> str:
    """Fingerprint of all uncommitted work, or ``"unknown"``.

    sha256 over ``git diff HEAD --binary`` followed by, for each untracked non-ignored
    path in sorted order, ``path + NUL + <git hash-object path>``.
    """
    root = _toplevel(cwd)
    if root is None:
        return UNKNOWN
    diff = _run_git(["diff", "HEAD", "--binary", "--no-color", "--no-ext-diff"], root)
    if diff is None:
        return UNKNOWN
    paths = untracked_files(root)
    if paths is None:
        return UNKNOWN
    shas = _hash_objects(paths, root)
    if shas is None:
        return UNKNOWN
    digest = hashlib.sha256(diff)
    for path, sha in zip(paths, shas):
        digest.update(path.encode("utf-8", errors="surrogateescape") + b"\0" + sha.encode("ascii"))
    return digest.hexdigest()


def collect_provenance(cwd: str | Path | None = None) -> dict[str, Any]:
    """Return the provenance block written into every evidence file."""
    paths = untracked_files(cwd)
    return {
        "git_head": git_head(cwd),
        "worktree_dirty": worktree_dirty(cwd),
        "worktree_diff_sha256": worktree_diff_sha256(cwd),
        "untracked_count": len(paths) if paths is not None else UNKNOWN,
    }
