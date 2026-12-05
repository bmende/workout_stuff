"""Repository checks preventing accidental inclusion of private artifacts."""

from __future__ import annotations

import subprocess
import sys
from pathlib import PurePosixPath

DENY_FILENAMES = {".env"}
DENY_SUFFIXES = {".fit", ".fit.gz", ".sqlite", ".sqlite3", ".db", ".token", ".pem"}
DENY_PARTS = {"raw", "exports", "tokens", "secrets", "data"}


def is_private_artifact(path: str) -> bool:
    candidate = PurePosixPath(path)
    lowered = str(candidate).lower()
    name = candidate.name.lower()
    personal_handoff = "handoff" in name or ("coach" in name and "context" in name)
    return (
        name in DENY_FILENAMES
        or personal_handoff
        or any(lowered.endswith(suffix) for suffix in DENY_SUFFIXES)
        or any(part.lower() in DENY_PARTS for part in candidate.parts)
    )


def tracked_private_artifacts(repo: str = ".") -> list[str] | None:
    """Return violations, or None if ``repo`` is not a Git worktree."""
    result = subprocess.run(
        ["git", "-C", repo, "ls-files", "--cached", "--others", "--exclude-standard"],
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        return None
    return sorted(path for path in result.stdout.splitlines() if is_private_artifact(path))


def main() -> int:
    violations = tracked_private_artifacts()
    if violations is None:
        print("not a Git repository; no tracked-artifact check was run", file=sys.stderr)
        return 2
    if violations:
        print("private artifacts found in Git candidate paths:", file=sys.stderr)
        print("\\n".join(violations), file=sys.stderr)
        return 1
    print("private artifact check passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
