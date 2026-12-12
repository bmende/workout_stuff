"""An advisory process lock for the local single-writer contract."""

from __future__ import annotations

import fcntl
import os
import stat
from contextlib import contextmanager
from pathlib import Path
from threading import local

_held = local()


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
        owned = getattr(_held, 'locks', {})
        key = (info.st_dev, info.st_ino)
        owned[key] = os.getpid()
        _held.locks = owned
        try:
            yield
        finally:
            del owned[key]
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextmanager
def _join_writer_lock(dir_fd):
    """Join only this thread's live, same-inode writer lock; otherwise acquire it."""
    name = Path('.writer.lock')
    try:
        info = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError:
        info = None
    owned = getattr(_held, 'locks', {})
    if info is not None and owned.get((info.st_dev, info.st_ino)) == os.getpid():
        yield
    else:
        with exclusive_lock(name, dir_fd=dir_fd):
            yield
