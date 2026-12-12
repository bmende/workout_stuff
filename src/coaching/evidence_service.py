"""Explicit single-input normalization using only private local acquisition storage."""

import io
import json
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256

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
    _utc,
    normalize_fit,
    normalize_strava,
)
from .sqlite_ids import next_positive_rowid_sql

MAX_JSON_BYTES = 16_000_000  # Per stored Strava component.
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


def _object(text):
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except (ValueError, TypeError, RecursionError):
        pass
    raise EvidenceError("Invalid or oversized stored Strava evidence")


def _strava(db, source_id, snapshot_id):
    rows = db.execute(
        """SELECT f.id, f.component, f.external_id, f.anchor_json, a.id AS acquisition_id,
                  a.parser_version, a.raw_sha256, s.external_id AS source_external_id,
                  f.anchor_generation, f.summary_fetch_id, f.detail_fetch_id,
                  CASE WHEN length(CAST(a.raw_json AS BLOB)) <= ? THEN a.raw_json END AS payload
           FROM strava_coherent_snapshots x
           JOIN source_records s ON s.id=x.source_id AND s.provider='strava'
           JOIN strava_fetches f ON f.source_id=x.source_id AND (
               (f.component='summary' AND f.id=x.summary_fetch_id) OR
               (f.component='detail' AND f.id=x.detail_fetch_id) OR
               (f.component='streams' AND f.id=x.streams_fetch_id))
           JOIN component_acquisitions a ON a.id=f.acquisition_id
               AND a.source_record_id=x.source_id AND a.component=f.component
               AND a.status='success'
           WHERE x.source_id=? AND x.id=?""",
        (MAX_JSON_BYTES, source_id, snapshot_id),
    ).fetchall()
    by_role = {row["component"]: row for row in rows}
    if set(by_role) != {"summary", "detail", "streams"}:
        raise EvidenceError("Coherent Strava snapshot unavailable for this source")
    payloads, refs = {}, {}
    for role, row in by_role.items():
        text = row["payload"]
        if not isinstance(text, str) or sha256(text.encode()).hexdigest() != row["raw_sha256"]:
            raise EvidenceError("Invalid or oversized stored Strava evidence")
        payloads[role] = _object(text)
        refs[role] = {"fetch_id": row["id"], "acquisition_id": row["acquisition_id"],
                      "acquisition_parser": row["parser_version"]}
        if row["external_id"] != row["source_external_id"]:
            raise EvidenceError("Strava snapshot identity mismatch")
    detail = payloads["detail"]
    start = _utc(detail.get("start_date"))
    elapsed = detail.get("elapsed_time")
    for role in ("summary", "detail"):
        raw, row = payloads[role], by_role[role]
        identifier = raw.get("id")
        anchor = [row["external_id"], start.isoformat() if start is not None else None, elapsed]
        if (type(identifier) is not int or not 0 < identifier < 2**63
                or str(identifier) != row["external_id"]
                or _utc(raw.get("start_date")) != start or raw.get("elapsed_time") != elapsed
                or row["anchor_json"] != json_text(anchor)):
            raise EvidenceError("Strava snapshot identity or anchor mismatch")
        bound = db.execute(
            """SELECT external_id, anchor_json, anchor_generation FROM strava_fetches
               WHERE id=? AND source_id=? AND component=?""",
            (by_role["streams"][f"{role}_fetch_id"], source_id, role),
        ).fetchone()
        generation = row["anchor_generation"]
        if (bound is None or type(generation) is not int or generation <= 0
                or tuple(bound) != (row["external_id"], row["anchor_json"], generation)):
            raise EvidenceError("Strava streams were bound to different metadata anchors")
        refs[role]["stream_bound_fetch_id"] = by_role["streams"][f"{role}_fetch_id"]
    evidence = normalize_strava(payloads["summary"], detail, payloads["streams"],
                                start=start, elapsed=elapsed)
    return evidence, "strava-keyed-json-v1", {"fetches": refs}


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
