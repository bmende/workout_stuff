"""An advisory process lock for the local single-writer contract."""

from __future__ import annotations

import fcntl
import os
import stat
from contextlib import contextmanager
from pathlib import Path


class ProcessLocked(RuntimeError):
    pass


@contextmanager
def exclusive_lock(path: Path, *, dir_fd: int | None = None):
    if dir_fd is None:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    elif path.name != str(path):
        raise ValueError("directory-relative lock requires a basename")
    try:
        fd = os.open(
            path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=dir_fd
        )
    except OSError as exc:
        raise ProcessLocked("writer lock is unavailable or unsafe") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise ProcessLocked("writer lock is unavailable or unsafe")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ProcessLocked("another coaching command is writing data") from exc
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
