"""Shared lock paths never follow symlinks or block on special files."""

import os

import pytest

from coaching.locks import ProcessLocked, exclusive_lock


@pytest.mark.parametrize("kind", ["symlink", "fifo", "directory"])
def test_unsafe_lock_rejected(tmp_path, kind):
    path = tmp_path / ".writer.lock"
    target = tmp_path / "target"
    target.write_text("unchanged")
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        path.mkdir()
    with pytest.raises(ProcessLocked, match="unsafe"):
        with exclusive_lock(path):
            pytest.fail("unsafe lock accepted")
    assert target.read_text() == "unchanged"


def test_lock_private_creation_and_contention(tmp_path):
    path = tmp_path / ".writer.lock"
    with exclusive_lock(path):
        assert path.stat().st_mode & 0o777 == 0o600
        with pytest.raises(ProcessLocked, match="another"):
            with exclusive_lock(path):
                pytest.fail("overlap")
    with exclusive_lock(path):
        pass
