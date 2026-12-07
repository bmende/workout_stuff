"""Original FIT import and complete-record deterministic coverage review."""

from __future__ import annotations

import gzip
import hashlib
import os
import stat
import tempfile
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import fitdecode

from .models import Review

MAX_FIT_BYTES = 50_000_000


class FitImportError(ValueError):
    pass


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def _decoder_path(source: Path, raw_dir: Path) -> Iterator[Path]:
    """Yield a FIT path, bounded and private when ``source`` is compressed."""
    if source.suffix.lower() != ".gz":
        yield source
        return

    temporary_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=raw_dir, prefix=f".{source.stem}.", suffix=".decoded.tmp", delete=False
        ) as out:
            temporary_name = out.name
            if stat.S_IMODE(os.fstat(out.fileno()).st_mode) != 0o600:
                raise FitImportError("temporary FIT file is not private")
            total = 0
            with gzip.open(source, "rb") as inp:
                while chunk := inp.read(1024 * 1024):
                    total += len(chunk)
                    if total > MAX_FIT_BYTES:
                        raise FitImportError("decompressed FIT exceeds byte limit")
                    out.write(chunk)
        Path(temporary_name).chmod(0o600)
        yield Path(temporary_name)
    finally:
        if temporary_name is not None:
            Path(temporary_name).unlink(missing_ok=True)


def import_fit(source: Path, raw_dir: Path) -> tuple[str, Path]:
    """Validate and content-address an explicit local FIT/FIT.GZ import."""
    try:
        source_size = source.stat().st_size
    except OSError as exc:
        raise FitImportError("FIT file is missing or exceeds byte limit") from exc
    if not source.is_file() or source_size > MAX_FIT_BYTES:
        raise FitImportError("FIT file is missing or exceeds byte limit")
    raw_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        raw_info = raw_dir.lstat()
    except OSError as exc:
        raise FitImportError("FIT storage directory is unavailable") from exc
    uid = getattr(os, "getuid", lambda: raw_info.st_uid)()
    if (
        stat.S_ISLNK(raw_info.st_mode)
        or not stat.S_ISDIR(raw_info.st_mode)
        or raw_info.st_uid != uid
        or raw_info.st_mode & 0o077
    ):
        raise FitImportError("FIT storage directory is not private")
    compressed = source.suffix.lower() == ".gz"
    try:
        with _decoder_path(source, raw_dir) as candidate:
            with fitdecode.FitReader(candidate) as reader:
                next(iter(reader), None)
    except (OSError, EOFError) as exc:
        raise FitImportError("FIT.GZ file is unreadable") from exc
    except FitImportError:
        raise
    except Exception as exc:
        raise FitImportError("file is not a readable FIT file") from exc

    digest = file_hash(source)
    suffix = ".fit.gz" if compressed else ".fit"
    stored = raw_dir / f"{digest}{suffix}"
    if not stored.exists():
        temporary_name: str | None = None
        try:
            fd, temporary_name = tempfile.mkstemp(
                dir=raw_dir, prefix=f".{digest}.", suffix=".raw.tmp"
            )
            os.fchmod(fd, 0o600)
            with source.open("rb") as source_handle, os.fdopen(fd, "wb") as temporary:
                fd = -1
                while chunk := source_handle.read(1024 * 1024):
                    temporary.write(chunk)
                temporary.flush()
                os.fsync(temporary.fileno())
            os.replace(temporary_name, stored)
            temporary_name = None
        finally:
            if temporary_name is not None:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass
    return digest, stored


def _valid(field: str, value: Any) -> bool:
    return (
        value is not None
        and not (field == "heart_rate" and value == 255)
        and isinstance(value, (int, float))
    )


def review_records(
    records: list[dict[str, Any]], laps: list[dict[str, Any]], activity_id: str
) -> Review:
    """Analyze decoder output completely; kept separate for deterministic fixtures."""
    fields: dict[str, dict[str, int]] = defaultdict(
        lambda: {"valid": 0, "missing": 0, "invalid": 0}
    )
    timestamps: list[datetime] = []
    for values in records:
        for name, value in values.items():
            fields[name]["valid" if _valid(name, value) else "invalid"] += 1
        for expected in ("timestamp", "heart_rate", "distance", "speed"):
            if expected not in values:
                fields[expected]["missing"] += 1
        timestamp = values.get("timestamp")
        if isinstance(timestamp, datetime):
            timestamps.append(timestamp)
    gaps = []
    for prior, current in zip(timestamps, timestamps[1:], strict=False):
        seconds = (current - prior).total_seconds()
        if seconds <= 0 or seconds > 10:
            gaps.append(seconds)
    limitations = ("timestamp_gaps_or_nonmonotonic",) if gaps else ()
    return Review(
        "fit",
        {
            "record_count": len(records),
            "lap_count": len(laps),
            "timestamp_gap_count": len(gaps),
            "laps": laps,
        },
        {"fields": dict(sorted(fields.items())), "timestamp_count": len(timestamps)},
        limitations,
        {
            "activity_id": str(activity_id),
            "original_fit": "available",
            "parser": f"fitdecode {getattr(fitdecode, '__version__', 'unknown')}",
        },
    )


def review_fit(path: Path, activity_id: str) -> Review:
    records: list[dict[str, Any]] = []
    laps: list[dict[str, Any]] = []
    raw_dir = path.parent
    try:
        with _decoder_path(path, raw_dir) as candidate:
            with fitdecode.FitReader(candidate) as reader:
                for frame in reader:
                    if not isinstance(frame, fitdecode.records.FitDataMessage):
                        continue
                    values = {field.name: field.value for field in frame.fields}
                    if frame.name == "record":
                        records.append(values)
                    elif frame.name == "lap":
                        laps.append(values)
    except FitImportError:
        raise
    except Exception as exc:
        raise FitImportError("FIT parser failed during review") from exc
    return review_records(records, laps, activity_id)
