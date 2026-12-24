"""Verified live COROS FIT completion. Callers hold the shared writer lock."""

import hashlib
import json
import os
import secrets
import sqlite3
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from .coros_maintenance_schema import has_current_fit
from .downloads import _DownloadReceipt, _validate_fit_bytes
from .fit_decode import MAX_FIT_BYTES, FitDecodeError, compat_parser, decode_fit
from .legacy_fit import (
    _DIGEST,
    _DIR_FLAGS,
    _MAX_JSON,
    LegacyFitStorageError,
    _check_conflicts,
    _check_retained_identity,
    _Namespace,
    _object,
    _open_data_directory,
    _private_db,
    _private_directory,
    _stamp,
    _unchanged,
    _Unresolved,
    _verify_file,
)
from .locks import ProcessLocked, _join_writer_lock, exclusive_lock
from .sqlite_ids import next_positive_rowid_sql
from .storage import utc_now


class LiveFitError(ValueError):
    """A fixed, safe-to-display FIT storage error."""


@contextmanager
def _namespace(store, directory, *, lock=False, join_writer=False):
    with ExitStack() as stack:
        try:
            data_fd = _open_data_directory(directory, stack)
            if store.path.parent.absolute() != directory.absolute():
                raise _Unresolved("database_directory_mismatch")
            if join_writer:
                stack.enter_context(_join_writer_lock(data_fd))
            elif lock:
                stack.enter_context(exclusive_lock(Path(".writer.lock"), dir_fd=data_fd))
            fd = os.open(
                store.path.name,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=data_fd,
            )
            stack.callback(os.close, fd)
            if not _private_db(os.fstat(fd)):
                raise _Unresolved("unsafe_database")
            namespace = _Namespace(store, data_fd, fd)
            namespace.check()
            yield namespace
            namespace.check()
        except ProcessLocked as exc:
            raise ProcessLocked(str(exc)) from None
        except (OSError, sqlite3.DatabaseError, LegacyFitStorageError, _Unresolved):
            raise LiveFitError(
                "COROS FIT storage or retained identity could not be verified"
            ) from None


@contextmanager
def _migrated_namespace(store, *, migrate=False):
    """Migrate only while owning the same checked lock used for local writes."""
    with ExitStack() as stack:
        if migrate:
            directory = store.path.parent
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            fd = _open_data_directory(directory, stack)
            stack.enter_context(_join_writer_lock(fd))
            store.migrate()
        with _namespace(store, store.path.parent, join_writer=True) as namespace:
            yield namespace


def fit_namespace(commands):
    return _namespace(commands.store, commands.data_dir)


def checked_source(db, pair, *, snapshot=False, include_legacy=False):
    label, sport = pair["labelId"], str(pair["sportType"])
    row = db.execute(
        """SELECT id, sport, CASE WHEN length(CAST(raw_json AS BLOB))<=? THEN raw_json END,
                  CASE WHEN length(CAST(fetched_at AS BLOB))<=128 THEN fetched_at END
           FROM source_records WHERE provider='coros' AND external_id=?""",
        (_MAX_JSON, label),
    ).fetchone()
    if row is None or row[1] != sport:
        raise _Unresolved("source_identity_mismatch")
    raw = _object(row[2], "malformed_source")
    if (
        raw.get("labelId") != label
        or type(raw.get("sportType")) is not int
        or str(raw["sportType"]) != sport
    ):
        raise _Unresolved("source_identity_mismatch")
    check_identity = _check_conflicts if include_legacy else _check_retained_identity
    check_identity(db, row[0], label, sport)
    if not snapshot:
        return row[0]
    if not isinstance(row[3], str) or not row[3].strip():
        raise _Unresolved("malformed_source_timestamp")
    return row[0], _json_hash([row[2], row[3]])


def _original_matches(row, name, size):
    return (
        row[0] in ("coros_provided_fit", "local_fit")
        and row[1] == f"raw/{name}"
        and type(row[2]) is int
        and row[2] == size
        and 0 < size <= MAX_FIT_BYTES
    )


def verified_completion(commands, pair):
    """Verify current bytes and reconcile the job before releasing the file pins."""
    with fit_namespace(commands) as namespace, ExitStack() as files, namespace.connection() as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        try:
            source_id = checked_source(db, pair)
        except _Unresolved:
            return False
        current = has_current_fit(db)
        selection = ('AND EXISTS (SELECT 1 FROM live_fit_current h '
                     'WHERE h.source_id=r.source_record_id AND h.sha256=r.sha256)' if current
                     else '')
        rows = db.execute(
            f"""SELECT r.sha256, f.source, f.relative_path, f.bytes
               FROM live_fit_source_file_relations r
               JOIN live_fit_acquisitions a ON (a.source_record_id,a.sha256,a.id)=
                                                (r.source_record_id,r.sha256,r.acquisition_id)
               JOIN original_files f ON f.sha256=r.sha256
               WHERE r.source_record_id=? AND a.label_id=? AND a.sport_type=? {selection}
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
                _mark_job_complete(db, source_id, pair, commands.clock())
                _checkpoint('during_verified_reconciliation')
                _unchanged(*verified)
                return True
    return False


def _promote(raw, name, data):
    """Publish a complete file, without replacing a pre-existing digest pathname."""
    raw.check()
    raw_fd = raw.fd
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
    raw.check()


def _complete(namespace, pair, intent, fit_pin, response_pin, *, job_clock=None):
    source_id, digest, size = (intent[k] for k in ("source_record_id", "sha256", "bytes"))
    name = f"{digest}.fit"
    parser, tool = intent["parser_version"], intent["tool"]
    delivery = "blob" if intent["delivery_proof"] == "base64-v1" else "url"
    provenance = _intent_response_reference(intent)
    os.fsync(fit_pin.fd)
    os.fsync(fit_pin.directory.fd)
    with namespace.connection() as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        if _intent(db, intent["id"]) != intent:
            raise LiveFitError("COROS FIT intent changed")
        if checked_source(db, pair, snapshot=True) != (source_id, intent["source_snapshot"]):
            raise _Unresolved("source_identity_changed")
        refresh_id = intent['refresh_id'] if 'refresh_id' in intent.keys() else None
        if _reprocess_provenance(intent) is not None:
            from .coros_fit_reprocess import _check_reprocess_selection

            _check_reprocess_selection(db, source_id, pair, provenance, intent_id=intent['id'])
        if refresh_id is not None and not db.execute(
            'SELECT 1 FROM coros_fit_refreshes WHERE id=? AND source_id=? AND intent_id=?',
            (refresh_id, source_id, intent['id']),
        ).fetchone():
            raise _Unresolved('invalid_refresh_binding')
        original = db.execute(
            "SELECT source, relative_path, bytes FROM original_files WHERE sha256=?",
            (digest,),
        ).fetchone()
        now = utc_now()
        if original is None:
            # The path is unique independently of the digest. Check under the write
            # transaction so a conflicting row is an unresolved intent, not a page failure.
            if db.execute(
                "SELECT 1 FROM original_files WHERE relative_path=?", (f"raw/{name}",),
            ).fetchone() is not None:
                raise _Unresolved("invalid_original_metadata")
            db.execute(
                f"""INSERT INTO original_files
                       (rowid, sha256, relative_path, source, acquired_at, parser_version, bytes)
                       VALUES ({next_positive_rowid_sql("original_files")}, ?, ?, ?, ?, ?, ?)""",
                (digest, f"raw/{name}", "coros_provided_fit", intent["acquired_at"], parser, size),
            )
        elif not _original_matches(original, name, size):
            raise _Unresolved("invalid_original_metadata")
        key = (source_id, digest)
        acquisition = db.execute(
            "SELECT id, label_id, sport_type FROM live_fit_acquisitions "
            "WHERE source_record_id=? AND sha256=?",
            key,
        ).fetchone()
        label, sport = pair["labelId"], str(pair["sportType"])
        if acquisition is None:
            acquisition_id = db.execute(
                """INSERT INTO live_fit_acquisitions
                       (source_record_id, sha256, label_id, sport_type, verified_at, parser_version,
                        tool, delivery, response_sha256, response_path)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    *key,
                    label,
                    sport,
                    now,
                    parser,
                    tool,
                    delivery,
                    provenance["sha256"],
                    provenance["path"],
                ),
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
                   )""",
            (*key, acquisition_id, *key),
        )
        db.execute(
            "INSERT INTO live_fit_intent_completions VALUES (?, ?, ?)",
            (intent["id"], *key),
        )
        job_time = job_clock() if job_clock is not None else datetime.fromisoformat(now).timestamp()
        if refresh_id is None:
            _mark_job_complete(db, source_id, pair, job_time)
        else:
            db.execute(
                """UPDATE coros_fit_refreshes SET state='completed', reason=NULL, updated_at=?
                   WHERE id=?""", (job_time, refresh_id),
            )
        _checkpoint("during_completion")
        fit_pin.check()
        response_pin.check()
    _checkpoint("after_completion_commit")


def _hash(data):
    return hashlib.sha256(data).hexdigest()


def _json_hash(value):
    return _hash(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())


@dataclass(frozen=True, repr=False)
class _Directory:
    parent: object
    name: str
    fd: int

    @property
    def parent_fd(self):
        return self.parent.fd if isinstance(self.parent, _Directory) else self.parent

    def check(self):
        if isinstance(self.parent, _Directory):
            self.parent.check()
        try:
            _private_directory(self.fd)
            entry = os.stat(self.name, dir_fd=self.parent_fd, follow_symlinks=False)
            if os.path.samestat(os.fstat(self.fd), entry):
                return
        except (OSError, _Unresolved):
            pass
        raise LiveFitError("COROS FIT directory changed or is unsafe")


def _directory(parent, name, files, *, missing=None):
    parent_fd = parent.fd if isinstance(parent, _Directory) else parent
    try:
        fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
    except FileNotFoundError:
        if isinstance(parent, _Directory):
            parent.check()
        if missing:
            raise _Unresolved(missing) from None
        raise LiveFitError("COROS FIT directory missing") from None
    except OSError:
        raise LiveFitError("COROS FIT directory is unsafe") from None
    files.callback(os.close, fd)
    directory = _Directory(parent, name, fd)
    directory.check()
    return directory


@dataclass(frozen=True, repr=False)
class _PinnedFile:
    directory: _Directory
    name: str
    fd: int
    before: os.stat_result

    def check(self):
        self.directory.check()
        try:
            entry = os.stat(self.name, dir_fd=self.directory.fd, follow_symlinks=False)
            if _stamp(self.before) == _stamp(os.fstat(self.fd)) == _stamp(entry):
                return
        except OSError:
            pass
        raise _Unresolved("file_changed")


def _snapshot(directory, name, limit, files, *, size=None):
    directory.check()
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory.fd)
        files.callback(os.close, fd)
        info = os.fstat(fd)
        if not _private_db(info):
            raise _Unresolved("unsafe_file")
        if not 0 < info.st_size <= limit or (size is not None and size != info.st_size):
            raise _Unresolved("size_mismatch")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            data = handle.read(info.st_size)
        pin = _PinnedFile(directory, name, fd, info)
        pin.check()
        if len(data) != info.st_size:
            raise _Unresolved("file_changed")
        return data, pin
    except FileNotFoundError:
        directory.check()
        raise _Unresolved("missing_file") from None
    except OSError:
        directory.check()
        raise _Unresolved("unsafe_file") from None


def _parser_version():
    try:
        return "strict-fit-v1/fitdecode==" + version("fitdecode")
    except PackageNotFoundError:
        raise _Unresolved("parser_unavailable") from None


def _parse(data, expected_parser):
    try:
        decode_fit(data, collect=False, expected_parser=expected_parser, allow_strict_chains=True)
    except FitDecodeError as exc:
        if str(exc) == 'parser_version_mismatch':
            raise _Unresolved('parser_version_mismatch') from None
        raise _Unresolved('invalid_fit') from None


def _checkpoint(stage):
    """Crash injection seam; no callback or automatic recovery in production."""


def _intent(db, intent_id):
    version = db.execute(
        'SELECT max(version) FROM schema_migrations WHERE version IN (13,15)',
    ).fetchone()[0]
    columns = '''id, source_record_id, provider, label_id, sport_type, source_snapshot,
                 sha256, bytes, parser_version, acquired_at, tool, delivery_proof,
                 response_sha256, response_path, request_sha256, url_sha256, final_url_sha256'''
    if version is not None:
        columns += ', refresh_id'
    if version == 15:
        # The namespace's text factory can return None for malformed UTF-8. Determine
        # presence in SQL and read only bounded bytes, before decoding explicitly.
        columns += ''', reprocess_provenance_json IS NOT NULL AS proof_present,
                       CASE WHEN typeof(reprocess_provenance_json)='text'
                              AND length(CAST(reprocess_provenance_json AS BLOB))<=512
                            THEN CAST(reprocess_provenance_json AS BLOB) END AS proof_bytes'''
    row = db.execute(f'SELECT {columns} FROM live_fit_intents WHERE id=?', (intent_id,)).fetchone()
    if row is None:
        return None
    intent = dict(row)
    if intent.pop('proof_present', False):
        proof = intent.pop('proof_bytes')
        if not isinstance(proof, bytes) or not proof or not proof.isascii():
            raise _Unresolved('invalid_reprocess_provenance')
        intent['reprocess_provenance_json'] = proof.decode('ascii')
    else:
        intent.pop('proof_bytes', None)
    return intent


def _verified_fit(raw, intent, files):
    digest = intent["sha256"]
    data, pin = _snapshot(raw, f"{digest}.fit", MAX_FIT_BYTES, files, size=intent["bytes"])
    if _hash(data) != digest:
        raise _Unresolved("digest_mismatch")
    return data, pin


def _mark_job_complete(db, source_id, pair, now):
    # Intent recovery remains usable on databases with schema 5–7.
    if db.execute('SELECT 1 FROM schema_migrations WHERE version=8').fetchone() is None:
        return
    db.execute(
        """UPDATE coros_fit_jobs SET state='completed', updated_at=?, reason=NULL
           WHERE source_id=? AND label_id=? AND sport_type=?""",
        (now, source_id, pair['labelId'], pair['sportType']),
    )


def _intent_response_reference(intent):
    from .coros_fit import _response_reference

    path, digest = intent['response_path'], intent['response_sha256']
    _, _, observation_id = _response_reference(path, digest)
    return {'path': path, 'sha256': digest, 'observation_id': observation_id}


def _reprocess_provenance(intent):
    if 'reprocess_provenance_json' in intent.keys():
        return intent['reprocess_provenance_json']
    return None


def _observation_ref(provenance):
    # Legacy pointers identify retained evidence, not a distinct provider invocation.
    return provenance.get('observation_id') or 'legacy:' + provenance['sha256']


def _validate_reprocess_proof(intent, encoded, fetched, kind, provenance):
    reason = 'invalid_reprocess_provenance'
    if not isinstance(encoded, str) or len(encoded) > 512 or not encoded.isascii():
        raise _Unresolved(reason)
    proof = _object(encoded, reason)
    if proof.keys() != {'kind', 'fetched_at_epoch_seconds', 'processed_at', 'observation_ref'}:
        raise _Unresolved(reason)
    processed = proof['processed_at']
    try:
        stamp = datetime.fromisoformat(processed)
        canonical = stamp.isoformat(timespec='microseconds')
    except (TypeError, ValueError, OverflowError):
        raise _Unresolved(reason) from None
    if (
        proof['kind'] != 'retained_response'
        or type(proof['fetched_at_epoch_seconds']) is not int
        or proof['fetched_at_epoch_seconds'] != fetched
        or _retained_fetch_time(fetched) != intent['acquired_at']
        or stamp.tzinfo != UTC
        or canonical != processed
        or proof['observation_ref'] != _observation_ref(provenance)
        or kind != 'blob'
        or intent['delivery_proof'] != 'base64-v1'
        or intent['refresh_id'] is not None
    ):
        raise _Unresolved(reason)


def _retained_fetch_time(value):
    if type(value) is not int or not 0 <= value <= 253402300799:
        raise _Unresolved('invalid_response_fetch_timestamp')
    return (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=value)).isoformat()


def commit_live_fit(namespace, pair, source, *, tool, provenance, retrieve=None, job_clock=None,
                    refresh_id=None, reprocess=False):
    """Prove delivery, commit intent on an owned connection, then promote and complete."""
    from .coros_fit import _embedded, _response
    from .coros_fit_reprocess import _check_reprocess_selection

    if reprocess and (retrieve is not None or refresh_id is not None):
        raise LiveFitError('Invalid COROS FIT reprocess mode')
    with ExitStack() as files:
        raw = _directory(namespace.data_fd, "raw", files)
        kind, value, request_digest, response_pin, fetched = _response(
            raw, provenance, tool, pair, files,
        )
        acquired_at = _retained_fetch_time(fetched) if reprocess else None
        if reprocess and kind != 'blob':
            raise _Unresolved('response_not_embedded')
        url_digest = final_url_digest = None
        if kind == "blob":
            data = _embedded(value)
            proof = "base64-v1"
        else:
            data, receipt = retrieve(value)
            proof = "approved-https-v1"
            url_digest = _hash(value.encode())
            if (
                not isinstance(receipt, _DownloadReceipt)
                or receipt.request_url_sha256 != url_digest
                or receipt.size != len(data)
                or receipt.sha256 != _hash(data)
                or not _DIGEST.fullmatch(receipt.final_url_sha256)
            ):
                raise _Unresolved("invalid_retrieval_receipt")
            final_url_digest = receipt.final_url_sha256
        size = len(data)
        if not 0 < size <= MAX_FIT_BYTES:
            raise _Unresolved("invalid_fit_size")
        parser = _validate_fit_bytes(data).parser
        digest = _hash(data)
        os.fsync(response_pin.fd)
        os.fsync(response_pin.directory.fd)
        os.fsync(raw.fd)
        os.fsync(namespace.data_fd)
        # A separate Store connection commits before publication; no caller savepoint.
        with namespace.connection() as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            if checked_source(db, pair, snapshot=True) != source:
                raise _Unresolved("source_identity_changed")
            extra = {}
            if refresh_id is not None:
                extra['refresh_id'] = refresh_id
            now = utc_now()
            if reprocess:
                _check_reprocess_selection(db, source[0], pair, provenance)
                extra['reprocess_provenance_json'] = json.dumps({
                    'kind': 'retained_response', 'fetched_at_epoch_seconds': fetched,
                    'processed_at': datetime.fromisoformat(now).isoformat(timespec='microseconds'),
                    'observation_ref': _observation_ref(provenance),
                }, sort_keys=True)
            columns = ''.join(f', {column}' for column in extra)
            placeholders = ', ?' * len(extra)
            intent_id = db.execute(
                f"""INSERT INTO live_fit_intents
                   (source_record_id, provider, label_id, sport_type, source_snapshot,
                    sha256, bytes, parser_version, acquired_at, tool, delivery_proof,
                    response_sha256, response_path, request_sha256, url_sha256, final_url_sha256
                    {columns})
                   VALUES (?, 'coros', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?{placeholders})""",
                (
                    source[0],
                    pair["labelId"],
                    str(pair["sportType"]),
                    source[1],
                    digest,
                    size,
                    parser,
                    acquired_at if reprocess else now,
                    tool,
                    proof,
                    provenance["sha256"],
                    provenance["path"],
                    request_digest,
                    url_digest,
                    final_url_digest,
                    *extra.values(),
                ),
            ).lastrowid
            intent = _intent(db, intent_id)
            _checkpoint("before_intent_commit")
            response_pin.check()
        _checkpoint("after_intent_commit")
        namespace.check()
        raw.check()
        _promote(raw, f"{digest}.fit", data)
        _checkpoint("after_promotion")
        del data, value
        _, fit_pin = _verified_fit(raw, intent, files)
        _complete(namespace, pair, intent, fit_pin, response_pin, job_clock=job_clock)
    return digest, size


@dataclass(frozen=True)
class FitRecoveryOutcome:
    intent_id: int
    status: str
    reason: str | None = None


@dataclass(frozen=True)
class FitRecoveryPage:
    outcomes: tuple[FitRecoveryOutcome, ...]
    next_cursor: int | None


def _recover_one(namespace, raw, intent_id):
    from .coros_commands import CorosCommandError
    from .coros_fit import _embedded, _response

    try:
        with namespace.connection() as db:
            intent = _intent(db, intent_id)
            if intent is None:
                raise LiveFitError("COROS FIT intent disappeared")
            if db.execute(
                "SELECT 1 FROM live_fit_intent_completions WHERE intent_id=?", (intent_id,)
            ).fetchone():
                return FitRecoveryOutcome(intent_id, "already_complete")
        if intent['parser_version'] not in (_parser_version(), compat_parser()):
            raise _Unresolved('parser_version_mismatch')
        if (
            not isinstance(intent["sha256"], str)
            or not _DIGEST.fullmatch(intent["sha256"])
            or type(intent["bytes"]) is not int
            or not 0 < intent["bytes"] <= MAX_FIT_BYTES
            or intent["provider"] != "coros"
            or not isinstance(intent["label_id"], str)
            or not isinstance(intent["acquired_at"], str)
            or not intent["acquired_at"].strip()
        ):
            raise _Unresolved("invalid_intent")
        try:
            sport = int(intent["sport_type"])
            if str(sport) != intent["sport_type"]:
                raise ValueError
        except (TypeError, ValueError):
            raise _Unresolved("invalid_intent") from None
        pair = {"labelId": intent["label_id"], "sportType": sport}
        provenance = _intent_response_reference(intent)
        with ExitStack() as files:
            try:
                kind, value, request_digest, response_pin, fetched = _response(
                    raw,
                    provenance,
                    intent["tool"],
                    pair,
                    files,
                )
            except CorosCommandError:
                raise _Unresolved("invalid_response_delivery") from None
            reprocess = _reprocess_provenance(intent)
            if reprocess is not None:
                _validate_reprocess_proof(intent, reprocess, fetched, kind, provenance)
            if request_digest != intent["request_sha256"]:
                raise _Unresolved("response_request_mismatch")
            delivered = None
            if kind == "blob" and intent["delivery_proof"] == "base64-v1":
                delivered = _embedded(value)
                if len(delivered) != intent["bytes"] or _hash(delivered) != intent["sha256"]:
                    raise _Unresolved("embedded_payload_mismatch")
                if reprocess is None:
                    delivered = None
            elif kind == "url" and intent["delivery_proof"] == "approved-https-v1":
                if (
                    _hash(value.encode(errors="surrogatepass")) != intent["url_sha256"]
                    or not isinstance(intent["final_url_sha256"], str)
                    or not _DIGEST.fullmatch(intent["final_url_sha256"])
                ):
                    raise _Unresolved("url_receipt_mismatch")
            else:
                raise _Unresolved("delivery_proof_mismatch")
            if reprocess is not None:
                from .coros_fit_reprocess import _check_reprocess_selection

                with namespace.connection() as db:
                    source_id = intent['source_record_id']
                    if checked_source(db, pair, snapshot=True) != (
                        source_id, intent['source_snapshot'],
                    ):
                        raise _Unresolved('source_identity_changed')
                    _check_reprocess_selection(db, source_id, pair, provenance, intent_id=intent_id)
            del value
            try:
                data, fit_pin = _verified_fit(raw, intent, files)
            except _Unresolved as exc:
                if delivered is None or str(exc) != 'missing_file':
                    raise
                # This is an explicitly approved embedded replay, not a new acquisition.
                _parse(delivered, intent['parser_version'])
                response_pin.check()
                _promote(raw, f"{intent['sha256']}.fit", delivered)
                del delivered
                _, fit_pin = _verified_fit(raw, intent, files)
            else:
                _parse(data, intent['parser_version'])
            _complete(namespace, pair, intent, fit_pin, response_pin)
        return FitRecoveryOutcome(intent_id, "recovered")
    except _Unresolved as exc:
        return FitRecoveryOutcome(intent_id, "unresolved", str(exc))


def recover_fit_intents(store, *, limit=5, cursor=0, migrate=False) -> FitRecoveryPage:
    """Explicit offline recovery. Migration, if requested, runs under the same lock."""
    if type(limit) is not int or not 1 <= limit <= 20:
        raise ValueError("invalid FIT recovery limit")
    if type(cursor) is not int or not 0 <= cursor <= (1 << 63) - 1:
        raise ValueError("invalid FIT recovery cursor")
    with _namespace(store, store.path.parent, lock=True) as namespace, ExitStack() as files:
        if migrate:
            store.migrate()
            namespace.check()
        with namespace.connection() as db:
            if db.execute("SELECT 1 FROM schema_migrations WHERE version=5").fetchone() is None:
                raise LiveFitError("FIT recovery requires schema 5")
            ids = [
                row[0]
                for row in db.execute(
                    "SELECT id FROM live_fit_intents WHERE id>? ORDER BY id LIMIT ?",
                    (cursor, limit + 1),
                )
            ]
        if not ids:
            return FitRecoveryPage((), None)
        raw = _directory(namespace.data_fd, "raw", files)
        outcomes = tuple(_recover_one(namespace, raw, intent_id) for intent_id in ids[:limit])
        raw.check()
        return FitRecoveryPage(outcomes, ids[limit - 1] if len(ids) > limit else None)
