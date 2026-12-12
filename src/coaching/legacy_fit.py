"""Explicit, bounded verification of legacy COROS FIT associations (no provider I/O)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from .acquisition_storage import json_text
from .fit import MAX_FIT_BYTES
from .locks import exclusive_lock
from .storage import Store, utc_now

_PREFIX = "coros:fit:"
_DIGEST = re.compile(r"[0-9a-f]{64}")
_SPORT = re.compile(r"0|-?[1-9][0-9]*")
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK
_MAX_SQLITE_INT = (1 << 63) - 1
_MAX_PAGE = 20
_MAX_CONFLICT_ROWS = 100
_MAX_JSON = 1_000_000


@dataclass(frozen=True)
class LegacyFitOutcome:
    state_id: int
    status: Literal["verified", "already_verified", "unresolved"]
    reason: str | None = None


@dataclass(frozen=True)
class LegacyFitPage:
    outcomes: tuple[LegacyFitOutcome, ...]
    next_cursor: int | None


class _Unresolved(Exception):
    """Contains a fixed reason code only."""


def _private_directory(fd: int) -> None:
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise _Unresolved("unsafe_directory")


def _open_data_directory(path: Path, stack: ExitStack) -> int:
    # Check every path component without resolving symlinks. Ancestors can be public
    # (e.g. /home), but the data and raw directories themselves must be owner-only.
    if ".." in path.parts:
        raise _Unresolved("unsafe_directory")
    absolute = path.absolute()
    with ExitStack() as parents:
        fd = os.open(absolute.anchor, _DIR_FLAGS)
        parents.callback(os.close, fd)
        for part in absolute.parts[1:]:
            child = os.open(part, _DIR_FLAGS, dir_fd=fd)
            parents.callback(os.close, child)
            fd = child
        _private_directory(fd)
        result = os.dup(fd)
        stack.callback(os.close, result)
        return result


class LegacyFitStorageError(RuntimeError):
    """A page could not safely access its storage; message contains no stored data."""


def _private_db(info: os.stat_result) -> bool:
    return stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077


@dataclass(frozen=True)
class _Namespace:
    store: Store
    data_fd: int
    db_fd: int

    def check(self) -> None:
        # SQLite opens by path, including its WAL sidecars. Verify that the path still
        # names the pinned directory and database at each transaction boundary.
        try:
            with ExitStack() as path_fds:
                path_fd = _open_data_directory(self.store.path.parent, path_fds)
                path_info = os.stat(self.store.path.name, dir_fd=path_fd, follow_symlinks=False)
                pinned_info = os.fstat(self.db_fd)
                if (os.path.samestat(os.fstat(path_fd), os.fstat(self.data_fd))
                        and _private_db(path_info) and _private_db(pinned_info)
                        and os.path.samestat(path_info, pinned_info)):
                    return
        except (OSError, _Unresolved):
            pass
        raise LegacyFitStorageError("legacy FIT storage identity changed or is unsafe")

    @contextmanager
    def connection(self):
        self.check()
        try:
            with self.store.connection() as db:
                self.check()
                db.text_factory = _decode_text
                yield db
                self.check()  # Store commits after the context body returns.
        except OSError:
            raise LegacyFitStorageError("legacy FIT database is unavailable or unsafe") from None
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as exc:
            # Driver errors may contain database values or filenames. Fail the page,
            # but preserve the fixed SQLite error code for diagnosis.
            code = getattr(exc, "sqlite_errorcode", None)
            detail = f" (SQLite code {code})" if type(code) is int else ""
            raise LegacyFitStorageError(f"legacy FIT database operation failed{detail}") from None
        except sqlite3.DatabaseError as exc:
            if getattr(exc, "sqlite_errorcode", None) not in (
                sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB,
            ):
                raise
            raise LegacyFitStorageError("legacy FIT database is corrupt or invalid") from None


def _decode_text(value: bytes) -> str | None:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        # Handle invalid TEXT as malformed evidence, not a SQLite error containing
        # a sample of the private text. BLOB values are still returned as bytes.
        return None


def _split_key(key: object) -> tuple[str, str] | None:
    if not isinstance(key, str) or not key.startswith(_PREFIX):
        return None
    label, sep, sport = key[len(_PREFIX):].rpartition(":")
    if not sep or not label.strip() or "\x00" in label or not _SPORT.fullmatch(sport):
        return None
    return label, sport


def _object(text: object, reason: str) -> dict:
    def pairs(items):
        result = dict(items)
        if len(result) != len(items):
            raise ValueError("duplicate JSON keys")
        return result

    def invalid_constant(_):
        raise ValueError("non-JSON constant")

    if isinstance(text, str) and len(text) <= _MAX_JSON:
        try:
            value = json.loads(text, object_pairs_hook=pairs, parse_constant=invalid_constant)
            if isinstance(value, dict):
                return value
        except (ValueError, RecursionError):
            pass
    raise _Unresolved(reason)


def _bounded_evidence(db: sqlite3.Connection, sql: str, *params) -> list[sqlite3.Row]:
    # These queries cap an indexed key range BEFORE looking for contradictions.
    rows = db.execute(sql, (*params, _MAX_CONFLICT_ROWS + 1)).fetchall()
    if len(rows) > _MAX_CONFLICT_ROWS:
        raise _Unresolved("conflict_check_limit")
    return rows


def _check_conflicts(db: sqlite3.Connection, source_id: int, label: str, sport: str) -> None:
    prefix = f"{_PREFIX}{label}"
    keys = _bounded_evidence(
        db, "SELECT key FROM state WHERE key>=? AND key<? LIMIT ?", prefix + ":", prefix + ";",
    )
    if any(row[0] is None for row in keys):
        raise _Unresolved("malformed_retained_identity")
    if any((pair := _split_key(row[0])) and pair[0] == label and pair[1] != sport for row in keys):
        raise _Unresolved("conflicting_sports")
    _check_retained_identity(db, source_id, label, sport)


def _check_retained_identity(db: sqlite3.Connection, source_id: int, label: str, sport: str):
    """Check retained provider evidence independently of the legacy marker."""
    for claimed_source, claimed_sport, valid in _bounded_evidence(
        db, """SELECT a.source_record_id, o.sport_type,
                      typeof(o.sport_type)='null' OR typeof(o.sport_type)='text'
               FROM coros_identity_observations o
               JOIN component_acquisitions a ON a.id=o.acquisition_id
               WHERE o.label_id=? LIMIT ?""", label,
    ):
        if claimed_source != source_id:
            raise _Unresolved("conflicting_source_binding")
        if not valid:
            raise _Unresolved("malformed_retained_identity")
        if claimed_sport is not None and claimed_sport != sport:
            raise _Unresolved("conflicting_sports")
    # A raw claim can differ from the declared observation. Do not trust the current
    # provider projection to filter out old history on a rekeyed source row.
    for claimed_source, claimed_sport in _bounded_evidence(
        db, """SELECT a.source_record_id,
                      CASE WHEN json_type(a.raw_json, '$.sportType')='integer'
                           THEN CAST(json_extract(a.raw_json, '$.sportType') AS TEXT) END
               FROM component_acquisitions a
               WHERE (CASE WHEN json_valid(a.raw_json)
                           THEN json_extract(a.raw_json, '$.labelId') END)=? LIMIT ?""", label,
    ):
        if claimed_source != source_id:
            raise _Unresolved("conflicting_source_binding")
        if claimed_sport is not None and claimed_sport != sport:
            raise _Unresolved("conflicting_sports")
    for row in _bounded_evidence(
        db, """SELECT a.status, o.outcome, o.label_id, o.sport_type,
                      o.label_id IS NOT NULL, o.sport_type IS NOT NULL,
                      CASE WHEN length(CAST(a.raw_json AS BLOB))<=? THEN a.raw_json END
               FROM component_acquisitions a
               LEFT JOIN coros_identity_observations o ON o.acquisition_id=a.id
               WHERE a.source_record_id=? LIMIT ?""", _MAX_JSON, source_id,
    ):
        status, outcome, claimed_label, claimed_sport, has_label, has_sport, raw_json = row
        if ((has_label and claimed_label != label) or (has_sport and claimed_sport != sport)
                or status not in ("success", "evidence_only") or outcome == "quarantined"):
            raise _Unresolved("conflicting_source_identity")
        raw = _object(raw_json, "malformed_retained_identity")
        raw_sport = raw.get("sportType")
        if (("labelId" in raw and raw["labelId"] != label) or
                ("sportType" in raw and (type(raw_sport) is not int or str(raw_sport) != sport))):
            raise _Unresolved("conflicting_source_identity")


def _stamp(info: os.stat_result) -> tuple:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
            info.st_uid, info.st_mode)


def _unchanged(fd: int, before: os.stat_result, raw_fd: int, name: str, data_fd: int) -> None:
    try:
        after = os.fstat(fd)
        entry = os.stat(name, dir_fd=raw_fd, follow_symlinks=False)
        raw_entry = os.stat("raw", dir_fd=data_fd, follow_symlinks=False)
        _private_directory(raw_fd)
    except (OSError, _Unresolved):
        raise _Unresolved("file_changed") from None
    if (not os.path.samestat(os.fstat(raw_fd), raw_entry)
            or _stamp(before) != _stamp(after) or _stamp(after) != _stamp(entry)):
        raise _Unresolved("file_changed")


def _verify_file(data_fd: int, name: str, size: int, digest: str, stack: ExitStack):
    try:
        raw_fd = os.open("raw", _DIR_FLAGS, dir_fd=data_fd)
        stack.callback(os.close, raw_fd)
        _private_directory(raw_fd)
    except FileNotFoundError:
        raise _Unresolved("missing_file") from None
    except OSError:
        raise _Unresolved("unsafe_directory") from None
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=raw_fd)
        stack.callback(os.close, fd)
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.getuid()
                or before.st_mode & 0o077):
            raise _Unresolved("unsafe_file")
        if before.st_size != size:
            raise _Unresolved("size_mismatch")
        actual = hashlib.sha256()
        remaining = size
        while chunk := os.read(fd, min(1024 * 1024, remaining + 1)):
            remaining -= len(chunk)
            if remaining < 0:
                raise _Unresolved("file_changed")
            actual.update(chunk)
        _unchanged(fd, before, raw_fd, name, data_fd)
        if remaining:
            raise _Unresolved("file_changed")
        if actual.hexdigest() != digest:
            raise _Unresolved("digest_mismatch")
        return fd, before, raw_fd, name, data_fd
    except FileNotFoundError:
        raise _Unresolved("missing_file") from None
    except OSError:
        raise _Unresolved("unsafe_file") from None


def _verify_one(namespace: _Namespace, state_id: int) -> LegacyFitOutcome:
    # The outer stack holds the file and directory FDs through commit or rollback.
    try:
        with ExitStack() as files, namespace.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                """SELECT key, CASE WHEN length(value_json)<=? THEN value_json END, updated_at
                   FROM state WHERE rowid=?""", (_MAX_JSON, state_id),
            ).fetchone()
            pair = _split_key(row[0]) if row is not None else None
            if pair is None:
                raise _Unresolved("malformed_key")
            label, sport = pair
            marker = _object(row[1], "malformed_state")
            if marker.get("status") != "downloaded":
                raise _Unresolved("not_downloaded")
            digest = marker.get("sha256")
            if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
                raise _Unresolved("invalid_digest")
            source = db.execute(
                """SELECT id, sport, CASE WHEN length(raw_json)<=? THEN raw_json END, fetched_at
                   FROM source_records WHERE provider='coros' AND external_id=?""",
                (_MAX_JSON, label),
            ).fetchone()
            if source is None:
                raise _Unresolved("missing_source")
            raw = _object(source[2], "malformed_source")
            raw_sport = raw.get("sportType")
            if (source[1] != sport or raw.get("labelId") != label
                    or type(raw_sport) is not int or str(raw_sport) != sport):
                raise _Unresolved("source_identity_mismatch")
            if not isinstance(row[2], str) or not row[2].strip():
                raise _Unresolved("malformed_state_timestamp")
            if not isinstance(source[3], str) or not source[3].strip():
                raise _Unresolved("malformed_source_timestamp")
            _check_conflicts(db, source[0], label, sport)
            original = db.execute(
                "SELECT source, relative_path, bytes FROM original_files WHERE sha256=?", (digest,),
            ).fetchone()
            if original is None:
                raise _Unresolved("missing_original")
            name = f"{digest}.fit"
            origin, path, size = original
            if (origin != "coros_provided_fit" or path != f"raw/{name}"
                    or type(size) is not int or not 0 < size <= MAX_FIT_BYTES):
                raise _Unresolved("invalid_original_metadata")
            verified_file = _verify_file(namespace.data_fd, name, size, digest, files)
            key = (source[0], digest)
            acquisition = db.execute(
                "SELECT id FROM fit_acquisitions WHERE source_record_id=? AND sha256=?", key,
            ).fetchone()
            if acquisition is None:
                provenance = json_text({
                    "legacy_state_sha256": hashlib.sha256(row[1].encode()).hexdigest(),
                    "legacy_state_updated_at": row[2],
                    "legacy_source_sha256": hashlib.sha256(source[2].encode()).hexdigest(),
                    "legacy_source_fetched_at": source[3],
                    "sport_type": sport,
                    "bytes": size,
                })
                acquisition_id = db.execute(
                    """INSERT INTO fit_acquisitions
                       (source_record_id, sha256, origin, verified_at, provenance_json)
                       VALUES (?, ?, 'legacy_coros_fit_verification_v1', ?, ?)""",
                    (*key, utc_now(), provenance),
                ).lastrowid
            else:
                acquisition_id = acquisition[0]
            inserted = db.execute(
                """INSERT INTO source_file_relations (source_record_id, sha256, acquisition_id)
                   VALUES (?, ?, ?) ON CONFLICT (source_record_id, sha256) DO NOTHING""",
                (*key, acquisition_id),
            ).rowcount
            _unchanged(*verified_file)
        return LegacyFitOutcome(state_id, "verified" if inserted else "already_verified")
    except _Unresolved as exc:
        return LegacyFitOutcome(state_id, "unresolved", str(exc))


def verify_legacy_coros_fit_associations(
    store: Store, *, limit: int = 5, cursor: int = 0, migrate: bool = False,
) -> LegacyFitPage:
    """Verify one page of an already migrated Store using its data directory writer lock.

    Resume with next_cursor, or start from zero to recheck prior unresolved entries.
    The cursor is a local state rowid, not an external activity identifier.
    """
    if type(limit) is not int or not 1 <= limit <= _MAX_PAGE:
        raise ValueError("invalid legacy FIT verification limit")
    if type(cursor) is not int or not 0 <= cursor <= _MAX_SQLITE_INT:
        raise ValueError("invalid legacy FIT verification cursor")
    store = Store(store.path.expanduser().absolute())
    with ExitStack() as directories:
        try:
            data_fd = _open_data_directory(store.path.parent, directories)
        except (OSError, _Unresolved):
            raise PermissionError("legacy FIT data directory is unavailable or unsafe") from None
        with exclusive_lock(Path(".writer.lock"), dir_fd=data_fd):
            try:
                db_fd = os.open(
                    store.path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=data_fd,
                )
                directories.callback(os.close, db_fd)
                if not _private_db(os.fstat(db_fd)):
                    raise PermissionError
            except OSError:
                raise LegacyFitStorageError(
                    "legacy FIT database is unavailable or unsafe",
                ) from None
            namespace = _Namespace(store, data_fd, db_fd)
            if migrate:
                namespace.check()
                store.migrate()
                namespace.check()
            with namespace.connection() as db:
                if db.execute(
                    "SELECT 1 FROM schema_migrations WHERE version=3",
                ).fetchone() is None:
                    raise ValueError("legacy FIT verification requires schema 3")
                if db.execute(
                    """SELECT 1 FROM state WHERE substr(key, 1, 10)='coros:fit:' AND rowid<=0
                       LIMIT 1""",
                ).fetchone() is not None:
                    raise LegacyFitStorageError(
                        "legacy FIT state has unsupported nonpositive row IDs",
                    )
                ids = [row[0] for row in db.execute(
                    """SELECT rowid FROM state WHERE substr(key, 1, 10)='coros:fit:' AND rowid>?
                       ORDER BY rowid LIMIT ?""", (cursor, limit + 1),
                )]
            outcomes = tuple(_verify_one(namespace, state_id) for state_id in ids[:limit])
    return LegacyFitPage(outcomes, ids[limit - 1] if len(ids) > limit else None)
