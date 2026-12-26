"""Optional integration check; skipped unless a usable Docker daemon is available."""

from __future__ import annotations

import base64
import json
import shutil
import subprocess
import uuid

import pytest
from _evidence_support import workout_fit


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker is not installed")
def test_container_persistence():
    try:
        subprocess.run(
            ["docker", "info"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except subprocess.CalledProcessError:
        pytest.skip("Docker daemon is unavailable to this user")

    image = "running-coach-test:local"
    subprocess.run(["docker", "build", "-t", image, "."], check=True)
    volume = f"running-coach-test-{uuid.uuid4().hex}"
    subprocess.run(["docker", "volume", "create", volume], check=True)
    try:
        mount = f"{volume}:/data"
        subprocess.run(
            ["docker", "run", "--rm", "--user", "0", "--entrypoint", "chown",
             "-v", mount, image, "10001:10001", "/data"],
            check=True,
        )

        def run(*args):
            return subprocess.run(
                ["docker", "run", "--rm", "-v", mount, image, *args],
                text=True,
                capture_output=True,
                check=True,
            )

        first = run("init")
        assert '"data_dir": "/data"' in first.stdout
        subprocess.run(
            ["docker", "run", "--rm", "-v", mount, "--entrypoint", "python",
             image, "-c", "import base64, os, sys; from pathlib import Path; "
             "from coaching.storage import Store; assert os.geteuid() == 10001; "
             "Path('/data/synthetic.fit').write_bytes(base64.b64decode(sys.argv[1])); "
             "Store(Path('/data/coaching.sqlite3')).create_activity("
             "'run', '2025-01-01T12:00:00Z', 5600)",
             base64.b64encode(workout_fit()).decode()],
            check=True,
        )
        imported = json.loads(run('import-fit', '/data/synthetic.fit').stdout)
        original = json.loads(run('review-fit', imported['sha256']).stdout)
        activity = json.loads(run('review-activity', '1', '--json').stdout)
        report_before = json.loads(run("review-week", "--week", "2024-12-30", "--json").stdout)
        assert report_before["current"]["canonical"]["total"]["workouts"] == 1
        assert report_before["current"]["canonical"]["total"]["distance_m"]["known_sum"] == 5600

        second = run("status")
        assert '"data_dir": "/data"' in second.stdout
        report_after = json.loads(run("review-week", "--week", "2024-12-30", "--json").stdout)
        assert report_after == report_before
        assert json.loads(run('review-fit', imported['sha256']).stdout) == original
        assert json.loads(run('review-activity', '1', '--json').stdout) == activity
        subprocess.run(
            ["docker", "run", "--rm", "-v", mount, "--entrypoint", "test",
             image, "-f", "/data/coaching.sqlite3"],
            check=True,
        )
    finally:
        subprocess.run(["docker", "volume", "rm", volume], check=True)
