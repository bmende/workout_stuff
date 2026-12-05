"""Optional integration check; skipped unless a usable Docker daemon is available."""

from __future__ import annotations

import shutil
import subprocess

import pytest


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker is not installed")
def test_container_persistence(tmp_path):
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
    data = tmp_path / "data"
    first = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{data}:/data", image, "init"],
        text=True,
        capture_output=True,
        check=True,
    )
    assert '"data_dir": "/data"' in first.stdout
    second = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{data}:/data", image, "status"],
        text=True,
        capture_output=True,
        check=True,
    )
    assert '"data_dir": "/data"' in second.stdout
    assert (data / "coaching.sqlite3").exists()
