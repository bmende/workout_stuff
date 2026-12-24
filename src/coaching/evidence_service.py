"""Explicit single-input normalization using only private local acquisition storage."""

import io
from contextlib import ExitStack
from dataclasses import dataclass

import fitdecode

from .acquisition_storage import json_text
from .legacy_fit import _DIGEST
from .live_fit import (
    LiveFitError,
    _directory,
    _migrated_namespace,
    _original_matches,
    _parser_version,
    _verified_fit,
    checked_source,
)
from .locks import ProcessLocked
from .normalized_evidence import (
    MAX_POINTS,
    RULES_VERSION,
    EvidenceError,
    normalize_fit,
    normalize_strava,
)
from .sqlite_ids import next_positive_rowid_sql
from .strava_snapshots import (
    _snapshot,
    _strava_inputs,
    _verified_retained_endpoint,
    last_good,
    metadata_bindings,
)

MAX_FIT_FRAMES = 250_000  # Includes definitions and ignored messages.
# fitdecode's default processor converts timestamp fields to UTC datetimes, without units.
_FIT_FIELDS = {
    "session": {"start_time": None, "timestamp": None, "total_elapsed_time": "s",
                "total_timer_time": "s", "total_distance": "m", "sport": None,
                "sub_sport": None},
    "record": {"timestamp": None, "distance": "m", "heart_rate": "bpm"},
    "event": {"timestamp": None, "event": None, "event_type": None, "event_group": None},
}


@dataclass(frozen=True)
class EvidenceVersion:
    id: int
    source_id: int
    parser_version: str
    rules_version: str
    fingerprint: str
    limitations: tuple[str, ...]


def _strava(db, source_id, snapshot_id):
    fetch_ids = db.execute(
        """SELECT summary_fetch_id, detail_fetch_id, streams_fetch_id
           FROM strava_coherent_snapshots WHERE source_id=? AND id=?""",
        (source_id, snapshot_id),
    ).fetchone()
    if fetch_ids is None:
        raise EvidenceError("Coherent Strava snapshot unavailable for this source")
    payloads, refs, start, elapsed = _strava_inputs(db, source_id, fetch_ids)
    evidence = normalize_strava(payloads["summary"], payloads["detail"], payloads["streams"],
                                start=start, elapsed=elapsed)
    return evidence, "strava-keyed-json-v1", {"fetches": refs}


def _reprocess_strava_source(db, source_id):
    current = db.execute(
        "SELECT id FROM strava_current_coherent_snapshots WHERE source_id=?", (source_id,),
    ).fetchone()
    if current is not None:
        return "already_current", current[0]
    summary, detail = metadata_bindings(db, source_id)
    streams = last_good(db, source_id, "streams")
    if summary is None or detail is None or streams is None:
        return "missing_heads", None
    if streams["time_end_seconds"] is not None:
        return "not_reprocessable", None
    if not db.execute(
        """SELECT 1 FROM current_components WHERE source_record_id=? AND component='summary'
           AND acquisition_id=?""", (source_id, summary["acquisition_id"]),
    ).fetchone():
        return "incoherent_heads", None
    fetch_ids = tuple(row["id"] for row in (summary, detail, streams))
    try:
        endpoint = _verified_retained_endpoint(db, source_id, fetch_ids)
    except EvidenceError:
        return "unverified_inputs", None
    if endpoint is None:
        return "invalid_time", None
    snapshot_id = _snapshot(db, source_id, retained_endpoint=endpoint)
    return ("derived", snapshot_id) if snapshot_id is not None else ("incoherent_heads", None)


def reprocess_strava(store, source_ids, *, migrate=False):
    """Derive snapshots from 1–20 explicit local current heads, never fetching from Strava."""
    if (not isinstance(source_ids, (list, tuple)) or not 1 <= len(source_ids) <= 20
            or any(type(i) is not int or not 0 < i < 2**63 for i in source_ids)
            or len(set(source_ids)) != len(source_ids)):
        raise EvidenceError("Select 1–20 distinct positive local Strava source IDs")
    try:
        with _migrated_namespace(store, migrate=migrate) as namespace, namespace.connection() as db:
            if not db.execute("SELECT 1 FROM schema_migrations WHERE version=14").fetchone():
                raise EvidenceError("Migrate the store to schema 14 before reprocessing Strava")
            db.execute("BEGIN IMMEDIATE")
            results = []
            for source_id in source_ids:
                status, snapshot_id = _reprocess_strava_source(db, source_id)
                results.append(dict(source_id=source_id, status=status, snapshot_id=snapshot_id))
            return results
    except (LiveFitError, ProcessLocked):
        raise EvidenceError("Local Strava evidence storage could not be verified") from None


def _decode_fit(data):
    messages = {name: [] for name in _FIT_FIELDS}
    headers = 0
    try:
        with fitdecode.FitReader(io.BytesIO(data), check_crc=fitdecode.CrcCheck.RAISE,
                                 error_handling=fitdecode.ErrorHandling.RAISE) as reader:
            for count, frame in enumerate(reader, 1):
                if count > MAX_FIT_FRAMES:
                    raise EvidenceError("FIT evidence frame budget exceeded")
                if isinstance(frame, fitdecode.records.FitHeader):
                    headers += 1
                    if headers > 1:
                        raise EvidenceError("Chained FIT files are not normalized")
                if not isinstance(frame, fitdecode.records.FitDataMessage):
                    continue
                # Even ignored messages may influence fitdecode's compressed clock.
                if frame.time_offset is not None:
                    raise EvidenceError("Unsupported compressed FIT evidence timestamp")
                expected = _FIT_FIELDS.get(frame.name)
                if expected is None:
                    continue
                records = messages[frame.name]
                if len(records) >= MAX_POINTS:
                    raise EvidenceError("FIT evidence record budget exceeded")
                values = {}
                for field in frame.fields:
                    if field.name not in expected:
                        continue
                    if (field.field_def is not None and not field.field_def.is_dev
                            and field.units == expected[field.name]):
                        values[field.name] = field.value
                records.append(values)
    except EvidenceError:
        raise
    except Exception:
        raise EvidenceError("FIT evidence could not be decoded") from None
    return normalize_fit(messages["session"], messages["record"], messages["event"])


def _coros(db, namespace, files, source_id, acquisition_id):
    row = db.execute(
        """SELECT a.sha256, a.parser_version, f.source, f.relative_path, f.bytes,
                  a.label_id, a.sport_type
           FROM live_fit_acquisitions a
           JOIN live_fit_source_file_relations r ON (r.source_record_id,r.sha256,r.acquisition_id)
               =(a.source_record_id,a.sha256,a.id)
           JOIN original_files f ON f.sha256=a.sha256
           JOIN source_records s ON s.id=a.source_record_id AND s.provider='coros'
               AND s.external_id=a.label_id
           WHERE a.id=? AND a.source_record_id=?""",
        (acquisition_id, source_id),
    ).fetchone()
    if row is None:
        raise EvidenceError("Verified COROS FIT acquisition unavailable for this source")
    digest, acquisition_parser, origin, path, size, label, sport = row
    if not isinstance(label, str) or not label or not isinstance(sport, str) or len(sport) > 20:
        raise EvidenceError("Invalid retained FIT identity")
    try:
        sport_code = int(sport)
    except ValueError:
        raise EvidenceError("Invalid retained FIT identity") from None
    if str(sport_code) != sport or not -(2**63) <= sport_code < 2**63:
        raise EvidenceError("Invalid retained FIT identity")
    pair = {"labelId": label, "sportType": sport_code}
    if checked_source(db, pair, include_legacy=True) != source_id:
        raise EvidenceError("Invalid retained FIT identity")
    if (not isinstance(digest, str) or not _DIGEST.fullmatch(digest)
            or not _original_matches((origin, path, size), f"{digest}.fit", size)):
        raise EvidenceError("Invalid retained FIT identity")
    raw = _directory(namespace.data_fd, "raw", files)
    data, pin = _verified_fit(raw, row, files)
    evidence = _decode_fit(data)
    return evidence, _parser_version(), {"acquisition_parser": acquisition_parser}, pin


def _save(db, source_id, ref_column, ref_id, parser, evidence, context):
    # Version identity is the exact input plus parser and rules, not the semantic digest.
    fingerprint = evidence.pop("fingerprint")
    evidence_text, context_text = json_text(evidence), json_text(context)
    key = (ref_id, parser, RULES_VERSION)
    previous = db.execute(
        f"""SELECT id, matching_fingerprint, evidence_json, context_json
            FROM normalized_evidence_versions
            WHERE {ref_column}=? AND parser_version=? AND rules_version=?""", key,
    ).fetchone()
    if previous is None:
        version_id = db.execute(
            f"""INSERT INTO normalized_evidence_versions
                  (id, source_id, {ref_column}, parser_version, rules_version,
                   matching_fingerprint, evidence_json, context_json)
                VALUES ({next_positive_rowid_sql('normalized_evidence_versions')},
                        ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
            (source_id, *key, fingerprint, evidence_text, context_text),
        ).fetchone()[0]
    else:
        version_id, *stored = previous
        if stored != [fingerprint, evidence_text, context_text]:
            raise EvidenceError("Normalized evidence changed without a version change")
    return EvidenceVersion(version_id, source_id, parser, RULES_VERSION, fingerprint,
                           tuple(evidence["limitations"]))


def _build(db, namespace, files, source_id, ref_id, use_strava):
    """Normalize using the lock owner's checked namespace and transaction."""
    pin = None
    if use_strava:
        column = 'strava_snapshot_id'
        evidence, parser, context = _strava(db, source_id, ref_id)
    else:
        column = 'coros_fit_acquisition_id'
        evidence, parser, context, pin = _coros(db, namespace, files, source_id, ref_id)
    result = _save(db, source_id, column, ref_id, parser, evidence, context)
    if pin is not None:
        pin.check()
    return result


def build_evidence(store, source_id, *, strava_snapshot_id=None, coros_fit_acquisition_id=None,
                   migrate=False):
    """Build one exact local input, which may be historical; never select by recency."""
    use_strava = strava_snapshot_id is not None
    ref_id = strava_snapshot_id if use_strava else coros_fit_acquisition_id
    if (use_strava == (coros_fit_acquisition_id is not None)
            or any(type(i) is not int or not 0 < i < 2**63 for i in (source_id, ref_id))):
        raise EvidenceError("Select one exact local evidence input and source")
    try:
        with _migrated_namespace(store, migrate=migrate) as namespace, ExitStack() as files:
            with namespace.connection() as db:
                if not db.execute("SELECT 1 FROM schema_migrations WHERE version=9").fetchone():
                    raise EvidenceError("Migrate the store to schema 9 before building evidence")
                # Identity checks and version insertion must see the same database state.
                db.execute("BEGIN IMMEDIATE")
                return _build(db, namespace, files, source_id, ref_id, use_strava)
    except (LiveFitError, ProcessLocked):
        message = "Local evidence storage or retained FIT could not be verified"
        raise EvidenceError(message) from None
