"""Verified live COROS FIT completion. Callers hold the shared writer lock."""

import hashlib
import io
import os
import secrets
import sqlite3
from contextlib import ExitStack, contextmanager
from importlib.metadata import version

from .downloads import _validate_fit
from .fit import MAX_FIT_BYTES
from .legacy_fit import (
    _DIGEST,
    _DIR_FLAGS,
    _MAX_JSON,
    LegacyFitStorageError,
    _check_retained_identity,
    _Namespace,
    _object,
    _open_data_directory,
    _private_db,
    _private_directory,
    _unchanged,
    _Unresolved,
    _verify_file,
)
from .sqlite_ids import next_positive_rowid_sql
from .storage import utc_now


class LiveFitError(ValueError):
    """A fixed, safe-to-display FIT storage error."""


@contextmanager
def fit_namespace(commands):
    with ExitStack() as stack:
        try:
            store = commands.store
            data_fd = _open_data_directory(commands.data_dir, stack)
            if store.path.parent.absolute() != commands.data_dir.absolute():
                raise _Unresolved("database_directory_mismatch")
            fd = os.open(
                store.path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=data_fd,
            )
            stack.callback(os.close, fd)
            if not _private_db(os.fstat(fd)):
                raise _Unresolved("unsafe_database")
            namespace = _Namespace(store, data_fd, fd)
            namespace.check()
            yield namespace
            namespace.check()
        except (OSError, sqlite3.DatabaseError, LegacyFitStorageError, _Unresolved):
            raise LiveFitError(
                "COROS FIT storage or retained identity could not be verified"
            ) from None


def checked_source(db, pair):
    label, sport = pair["labelId"], str(pair["sportType"])
    row = db.execute(
        """SELECT id, sport, CASE WHEN length(CAST(raw_json AS BLOB))<=? THEN raw_json END
           FROM source_records WHERE provider='coros' AND external_id=?""", (_MAX_JSON, label),
    ).fetchone()
    if row is None or row[1] != sport:
        raise _Unresolved("source_identity_mismatch")
    raw = _object(row[2], "malformed_source")
    if (raw.get("labelId") != label or type(raw.get("sportType")) is not int
            or str(raw["sportType"]) != sport):
        raise _Unresolved("source_identity_mismatch")
    _check_retained_identity(db, row[0], label, sport)
    return row[0]


def _original_matches(row, name, size):
    return (row[0] in ("coros_provided_fit", "local_fit") and row[1] == f"raw/{name}"
            and type(row[2]) is int and row[2] == size and 0 < size <= MAX_FIT_BYTES)


def verified_completion(commands, pair):
    """Return true only for a retained relation with currently intact source and bytes."""
    with fit_namespace(commands) as namespace, ExitStack() as files, namespace.connection() as db:
        db.execute("BEGIN")
        try:
            source_id = checked_source(db, pair)
        except _Unresolved:
            return False
        rows = db.execute(
            """SELECT r.sha256, f.source, f.relative_path, f.bytes
               FROM live_fit_source_file_relations r
               JOIN live_fit_acquisitions a ON (a.source_record_id,a.sha256,a.id)=
                                                (r.source_record_id,r.sha256,r.acquisition_id)
               JOIN original_files f ON f.sha256=r.sha256
               WHERE r.source_record_id=? AND a.label_id=? AND a.sport_type=?
               ORDER BY a.id DESC LIMIT 20""",
            (source_id, pair["labelId"], str(pair["sportType"])),
        )
        for digest, origin, path, size in rows:
            if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
                continue
            name = f"{digest}.fit"
            if not _original_matches((origin, path, size), name, size):
                continue
            with ExitStack() as attempt:
                try:
                    verified = _verify_file(namespace.data_fd, name, size, digest, attempt)
                    _unchanged(*verified)
                except _Unresolved:
                    continue
                files.enter_context(attempt.pop_all())
                return True
    return False


def _promote(namespace, name, data):
    """Publish a complete file, without replacing a pre-existing digest pathname."""
    with ExitStack() as files:
        raw_fd = os.open("raw", _DIR_FLAGS, dir_fd=namespace.data_fd)
        files.callback(os.close, raw_fd)
        _private_directory(raw_fd)
        try:
            os.stat(name, dir_fd=raw_fd, follow_symlinks=False)
        except FileNotFoundError:
            temporary = f".fit-{secrets.token_hex(16)}.tmp"
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=raw_fd)
            try:
                with os.fdopen(fd, "wb") as output:
                    output.write(data)
                    output.flush()
                    os.fsync(output.fileno())
                try:
                    os.link(temporary, name, src_dir_fd=raw_fd, dst_dir_fd=raw_fd)
                except FileExistsError:
                    pass  # The caller verifies the existing entry before committing.
            finally:
                os.unlink(temporary, dir_fd=raw_fd)
            os.fsync(raw_fd)


def commit_live_fit(namespace, pair, source_id, data, *, tool, delivery, provenance):
    """Validate one byte snapshot, then commit original metadata, evidence and relation.

    A failed commit may leave unassociated bytes, never a completion record.
    """
    size = len(data)
    if not 0 < size <= MAX_FIT_BYTES:
        raise LiveFitError("COROS FIT payload is empty or exceeds byte limit")
    _validate_fit(io.BytesIO(data))
    digest = hashlib.sha256(data).hexdigest()
    name = f"{digest}.fit"
    parser = "fitdecode==" + version("fitdecode")
    _promote(namespace, name, data)
    with ExitStack() as files:
        verified = _verify_file(namespace.data_fd, name, size, digest, files)
        with namespace.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            if checked_source(db, pair) != source_id:
                raise _Unresolved("source_identity_changed")
            original = db.execute(
                "SELECT source, relative_path, bytes FROM original_files WHERE sha256=?", (digest,),
            ).fetchone()
            now = utc_now()
            if original is None:
                db.execute(
                    f"""INSERT INTO original_files
                       (rowid, sha256, relative_path, source, acquired_at, parser_version, bytes)
                       VALUES ({next_positive_rowid_sql('original_files')}, ?, ?, ?, ?, ?, ?)""",
                    (digest, f"raw/{name}", "coros_provided_fit", now, parser, size),
                )
            elif not _original_matches(original, name, size):
                raise _Unresolved("invalid_original_metadata")
            key = (source_id, digest)
            acquisition = db.execute(
                "SELECT id, label_id, sport_type FROM live_fit_acquisitions "
                "WHERE source_record_id=? AND sha256=?", key,
            ).fetchone()
            label, sport = pair["labelId"], str(pair["sportType"])
            if acquisition is None:
                acquisition_id = db.execute(
                    """INSERT INTO live_fit_acquisitions
                       (source_record_id, sha256, label_id, sport_type, verified_at, parser_version,
                        tool, delivery, response_sha256, response_path)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (*key, label, sport, now, parser, tool, delivery,
                     provenance["sha256"], provenance["path"]),
                ).lastrowid
            else:
                acquisition_id = acquisition[0]
                if (acquisition[1], acquisition[2]) != (label, sport):
                    raise _Unresolved("source_identity_changed")
            db.execute(
                """INSERT INTO live_fit_source_file_relations
                   (source_record_id, sha256, acquisition_id)
                   SELECT ?, ?, ? WHERE NOT EXISTS (
                       SELECT 1 FROM live_fit_source_file_relations
                       WHERE source_record_id=? AND sha256=?
                   )""", (*key, acquisition_id, *key),
            )
            _unchanged(*verified)
    return digest, size
