from __future__ import annotations

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# GitHub rejects pushes containing any file >= 100 MiB (GH001); keep headroom so
# CI fails before a scheduled automation push is rejected.
MAX_TRACKED_FILE_BYTES = 95 * 1024 * 1024


def test_tracked_files_stay_below_github_push_limit() -> None:
    tracked = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, check=True, capture_output=True
    ).stdout.decode("utf-8").split("\0")
    oversized = []
    for name in filter(None, tracked):
        path = ROOT / name
        if path.is_file() and path.stat().st_size > MAX_TRACKED_FILE_BYTES:
            oversized.append(f"{name}: {path.stat().st_size:,} bytes")
    assert not oversized, "Tracked files near GitHub's 100 MiB limit: " + "; ".join(oversized)
