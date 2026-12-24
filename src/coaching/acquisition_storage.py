"""Versioned provider acquisitions and the storage contract for matching inputs."""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from .sqlite_ids import next_positive_rowid_sql

MIGRATION_2 = """
CREATE TABLE component_acquisitions (
    id INTEGER PRIMARY KEY,
    source_record_id INTEGER NOT NULL REFERENCES source_records(id),
    component TEXT NOT NULL CHECK (component IN ('legacy_summary', 'summary', 'detail', 'streams')),
    status TEXT NOT NULL CHECK (status IN ('evidence_only', 'success', 'quarantined')),
    raw_json TEXT NOT NULL,
    raw_sha256 TEXT NOT NULL,
    provenance_json TEXT NOT NULL,
    identity_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    normalizer_version TEXT NOT NULL,
    evidence_schema_version INTEGER NOT NULL,
    evidence_json TEXT NOT NULL,
    matching_fingerprint TEXT NOT NULL,
    CHECK (status = 'quarantined' OR (component = 'legacy_summary') = (status = 'evidence_only')),
    UNIQUE (source_record_id, component, status, parser_version, normalizer_version,
            raw_sha256, matching_fingerprint, identity_json),
    UNIQUE (source_record_id, id),
    UNIQUE (source_record_id, component, id)
);
CREATE TRIGGER component_acquisitions_no_update BEFORE UPDATE ON component_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'component acquisition is immutable');
END;
CREATE TRIGGER component_acquisitions_no_delete BEFORE DELETE ON component_acquisitions
BEGIN
    SELECT RAISE(ABORT, 'component acquisition is immutable');
END;
CREATE TABLE current_components (
    source_record_id INTEGER NOT NULL,
    component TEXT NOT NULL,
    acquisition_id INTEGER NOT NULL,
    PRIMARY KEY (source_record_id, component),
    FOREIGN KEY (source_record_id, component, acquisition_id)
        REFERENCES component_acquisitions(source_record_id, component, id)
);
CREATE TRIGGER current_components_no_quarantine_insert BEFORE INSERT ON current_components
WHEN (SELECT status FROM component_acquisitions WHERE id = NEW.acquisition_id) = 'quarantined'
BEGIN
    SELECT RAISE(ABORT, 'quarantined acquisition cannot be current');
END;
CREATE TRIGGER current_components_no_quarantine_update BEFORE UPDATE ON current_components
WHEN (SELECT status FROM component_acquisitions WHERE id = NEW.acquisition_id) = 'quarantined'
BEGIN
    SELECT RAISE(ABORT, 'quarantined acquisition cannot be current');
END;
CREATE TABLE coros_identity_observations (
    acquisition_id INTEGER PRIMARY KEY REFERENCES component_acquisitions(id),
    label_id TEXT,
    sport_type TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN ('accepted', 'unverified', 'quarantined')),
    CHECK (outcome != 'accepted' OR (label_id IS NOT NULL AND sport_type IS NOT NULL))
);
CREATE TRIGGER coros_identity_observations_no_replace BEFORE INSERT ON coros_identity_observations
WHEN EXISTS (SELECT 1 FROM coros_identity_observations WHERE acquisition_id=NEW.acquisition_id)
BEGIN
    SELECT RAISE(ABORT, 'COROS identity observation is immutable');
END;
CREATE TRIGGER coros_identity_observations_no_update BEFORE UPDATE ON coros_identity_observations
BEGIN
    SELECT RAISE(ABORT, 'COROS identity observation is immutable');
END;
CREATE TRIGGER coros_identity_observations_no_delete BEFORE DELETE ON coros_identity_observations
BEGIN
    SELECT RAISE(ABORT, 'COROS identity observation is immutable');
END;
"""

EVIDENCE_SCHEMA_VERSION = 1
SUMMARY_VERSION = "projected-summary-v1"
_COMPONENTS = {"summary", "detail", "streams"}
_TOKEN = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_DIGEST = re.compile(r"[a-f0-9]{64}\Z")
_FIELDS = {
    "sport", "sport_subtype", "started_at_utc", "ended_at_utc", "elapsed_seconds",
    "timer_seconds", "distance_m", "series",
}
_SERIES = {"time", "distance", "heart_rate", "moving"}
_SERIES_FIELDS = {"sha256", "sample_count", "covered_seconds", "max_gap_seconds"}


@dataclass(frozen=True)
class AcquisitionResult:
    acquisition_id: int
    status: str


def json_text(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _timestamp(value: object) -> str:
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value)
            if dt.utcoffset() is not None:
                return dt.astimezone(UTC).isoformat()
        except (ValueError, OverflowError):
            pass
    raise ValueError("matching timestamps must include an offset")


def _number(value: object) -> float:
    if type(value) in (int, float):
        try:
            if math.isfinite(value) and value >= 0:
                return float(value) or 0.0
        except OverflowError:
            pass
    raise ValueError("matching measurements must be finite non-negative numbers")


def _fields(value: object, allowed: set[str]) -> dict:
    if not isinstance(value, dict) or value.keys() - allowed:
        raise ValueError("unknown matching input fields or invalid object shape")
    return value


def normalize_evidence(inputs: dict) -> dict:
    """Validate schema 1. Series digests describe aligned normalized samples, never raw bytes.

    Producers must hash normalized series including missing samples; time retains elapsed
    offsets. Coverage fields may describe that series in seconds. This layer validates the
    shape, not the series, the provider claims, or coherence across components.
    """
    evidence = {}
    for key, value in _fields(inputs, _FIELDS).items():
        if value is None:
            continue
        if key == "sport":
            if not isinstance(value, str) or not _TOKEN.fullmatch(value):
                raise ValueError("matching sport must be a normalized token")
            evidence[key] = value
        elif key == "sport_subtype":
            if value not in ("outdoor", "virtual", "e_bike", "unknown"):
                raise ValueError("unknown matching sport subtype")
            evidence[key] = value
        elif key in ("started_at_utc", "ended_at_utc"):
            evidence[key] = _timestamp(value)
        elif key == "series":
            series = _fields(value, _SERIES)
            if series and "time" not in series:
                raise ValueError("matching series require a time digest")
            if series:
                evidence[key] = {name: _normalize_series(item) for name, item in series.items()}
        else:
            evidence[key] = _number(value)
    return evidence


def _normalize_series(value: object) -> dict:
    item = _fields(value, _SERIES_FIELDS)
    digest = item.get("sha256")
    count = item.get("sample_count")
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise ValueError("invalid matching series digest")
    if type(count) is not int or count < 1:
        raise ValueError("matching series must have a positive integer sample count")
    return {
        "sha256": digest,
        "sample_count": count,
        **{
            key: _number(item[key])
            for key in ("covered_seconds", "max_gap_seconds")
            if key in item
        },
    }


def projected_evidence(
    sport: object,
    started_at_utc: object,
    distance_m: object,
    *,
    elapsed_seconds: object = None,
    ended_at_utc: object = None,
) -> dict:
    """Conservatively project explicit summary inputs without interpreting opaque raw data."""
    evidence = {}
    for key, value in (
        ("sport", sport), ("started_at_utc", started_at_utc), ("distance_m", distance_m),
        ("elapsed_seconds", elapsed_seconds), ("ended_at_utc", ended_at_utc),
    ):
        try:
            evidence.update(normalize_evidence({key: value}))
        except ValueError:
            # Old callers could store unvalidated projections; preserve them outside matching.
            continue
    return evidence


@contextmanager
def acquisition_write(db: sqlite3.Connection) -> Iterator[None]:
    """Roll back one write on failure, without committing a caller-owned transaction."""
    if not db.in_transaction:
        db.execute("BEGIN")
    db.execute("SAVEPOINT acquisition_write")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK TO SAVEPOINT acquisition_write")
        raise
    finally:
        db.execute("RELEASE SAVEPOINT acquisition_write")


def _append(
    db: sqlite3.Connection,
    source_id: int,
    component: str,
    status: str,
    raw_json: str,
    provenance_json: str,
    fetched_at: str,
    parser_version: str,
    normalizer_version: str,
    evidence: dict,
    identity: tuple[str | None, str | None] | None = None,
    *,
    promote: bool = True,
) -> AcquisitionResult:
    evidence_json = json_text(evidence)
    fingerprint = _sha256(f"matching-evidence-v{EVIDENCE_SCHEMA_VERSION}:{evidence_json}")
    key = (source_id, component, status, parser_version, normalizer_version,
           _sha256(raw_json), fingerprint, json_text(identity))
    db.execute(
        f"""INSERT INTO component_acquisitions (
               id, source_record_id, component, status, parser_version, normalizer_version,
               raw_sha256, matching_fingerprint, identity_json, raw_json, provenance_json,
               fetched_at, evidence_schema_version, evidence_json
           ) SELECT {next_positive_rowid_sql('component_acquisitions')},
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
           WHERE NOT EXISTS (
               SELECT 1 FROM component_acquisitions
               WHERE source_record_id=? AND component=? AND status=? AND parser_version=?
                     AND normalizer_version=? AND raw_sha256=? AND matching_fingerprint=?
                     AND identity_json=?
           )""",
        (*key, raw_json, provenance_json, fetched_at, EVIDENCE_SCHEMA_VERSION, evidence_json, *key),
    )
    acquisition_id = db.execute(
        """SELECT id FROM component_acquisitions
           WHERE source_record_id=? AND component=? AND status=? AND parser_version=?
                 AND normalizer_version=? AND raw_sha256=? AND matching_fingerprint=?
                 AND identity_json=?""",
        key,
    ).fetchone()[0]
    if promote and status != "quarantined":
        db.execute(
            """INSERT INTO current_components (source_record_id, component, acquisition_id)
               VALUES (?, ?, ?)
               ON CONFLICT (source_record_id, component) DO UPDATE SET
                   acquisition_id=excluded.acquisition_id
               WHERE current_components.acquisition_id != excluded.acquisition_id""",
            (source_id, component, acquisition_id),
        )
    return AcquisitionResult(acquisition_id, status)


def _raw_coros_identity(payload: object) -> tuple[tuple[str | None, str | None], bool]:
    """Read top-level identity fields; a missing key is not a malformed claim."""
    if not isinstance(payload, dict):
        return (None, None), False
    label, sport = payload.get("labelId"), payload.get("sportType")
    pair = (
        label if isinstance(label, str) and label.strip() else None,
        str(sport) if type(sport) is int else None,
    )
    malformed = any(
        key in payload and value is None
        for key, value in zip(("labelId", "sportType"), pair, strict=True)
    )
    return pair, malformed


def _coros_sport_conflicts(provider_sport: str | None, evidence_sport: object) -> bool:
    """Compare decimal code strings numerically; named sports have no mapping here."""
    if provider_sport is None or not isinstance(evidence_sport, str):
        return False
    if re.fullmatch(r"-?[0-9]+", evidence_sport) is None:
        return False
    return provider_sport != str(int(evidence_sport))


def _observe_identity(
    db: sqlite3.Connection, result: AcquisitionResult, pair: tuple[str | None, str | None],
    outcome: str,
) -> None:
    db.execute(
        """INSERT INTO coros_identity_observations (acquisition_id, label_id, sport_type, outcome)
           SELECT ?, ?, ?, ? WHERE NOT EXISTS (
               SELECT 1 FROM coros_identity_observations WHERE acquisition_id=?
           )""",
        (result.acquisition_id, *pair, outcome, result.acquisition_id),
    )


def record_component(
    db: sqlite3.Connection,
    source_id: int,
    component: str,
    raw_payload: object,
    *,
    matching_inputs: dict,
    fetched_at: str,
    parser_version: str,
    normalizer_version: str,
    provenance: dict | None = None,
    coros_identity: tuple[str, int] | None = None,
    promote: bool = True,
    _compatibility_summary: bool = False,
    _projected_sport: str | None = None,
) -> AcquisitionResult:
    if component not in _COMPONENTS:
        raise ValueError("unknown acquisition component")
    if not all(isinstance(v, str) and v.strip() for v in (parser_version, normalizer_version)):
        raise ValueError("parser and normalizer versions are required")
    if provenance is not None and not isinstance(provenance, dict):
        raise ValueError("acquisition provenance must be an object")
    evidence = normalize_evidence(matching_inputs)
    raw_json, provenance_json = json_text(raw_payload), json_text(provenance or {})
    row = db.execute(
        "SELECT provider, external_id FROM source_records WHERE id=?", (source_id,)
    ).fetchone()
    if row is None:
        raise ValueError("unknown source record")
    provider, external_id = row
    status = "success"
    if provider == "coros":
        raw_pair, malformed = _raw_coros_identity(raw_payload)
        if _compatibility_summary:
            pair = raw_pair
            # This writer expects a full pair if either provider field is supplied.
            raw_conflict = malformed or (None in pair and pair != (None, None))
            sport_conflict = pair[1] is not None and _projected_sport not in (None, pair[1])
        else:
            if not isinstance(coros_identity, tuple) or len(coros_identity) != 2:
                raise ValueError("COROS acquisitions require a label and integer sport")
            pair, invalid = _raw_coros_identity(
                dict(zip(("labelId", "sportType"), coros_identity, strict=True))
            )
            if invalid:
                raise ValueError("COROS acquisitions require a label and integer sport")
            raw_conflict = malformed or any(
                raw is not None and raw != declared
                for raw, declared in zip(raw_pair, pair, strict=True)
            )
            sport_conflict = _coros_sport_conflicts(pair[1], evidence.get("sport"))
        accepted = db.execute(
            """SELECT o.sport_type FROM coros_identity_observations o
               JOIN component_acquisitions a ON a.id=o.acquisition_id
               WHERE a.source_record_id=? AND o.outcome='accepted' LIMIT 1""",
            (source_id,),
        ).fetchone()
        label, sport = pair
        complete = label is not None and sport is not None
        if (
            raw_conflict
            or (label is not None and label != external_id)
            or sport_conflict
            or (accepted is not None and (not complete or accepted[0] != sport))
        ):
            status, outcome = "quarantined", "quarantined"
        else:
            outcome = "accepted" if complete else "unverified"
    elif coros_identity is not None:
        raise ValueError("COROS identity is only applicable to COROS sources")
    result = _append(
        db, source_id, component, status, raw_json, provenance_json, fetched_at,
        parser_version, normalizer_version, evidence, pair if provider == "coros" else None,
        promote=promote,
    )
    if provider == "coros":
        _observe_identity(db, result, pair, outcome)
    return result


def backfill_legacy(db: sqlite3.Connection) -> None:
    """Copy exact stored JSON and fetch timestamps without inferring acquisitions or links."""
    for row in db.execute(
        """SELECT id, provider, external_id, sport, started_at_utc, distance_m, raw_json, fetched_at
           FROM source_records ORDER BY id"""
    ):
        source_id, provider, external_id, sport, start, distance, raw_json, fetched_at = row
        evidence = projected_evidence(sport, start, distance)
        pair = None
        status = "evidence_only"
        if provider == "coros":
            try:
                payload = json.loads(raw_json)
            except ValueError:
                payload = None
            pair, malformed = _raw_coros_identity(payload)
            label, observed_sport = pair
            if (
                malformed
                or (label is not None and label != external_id)
                or (observed_sport is not None and sport not in (None, observed_sport))
            ):
                status = outcome = "quarantined"
            elif label is not None and observed_sport is not None:
                outcome = "accepted"
            else:
                outcome = "unverified"
        result = _append(
            db, source_id, "legacy_summary", status, raw_json,
            '{"origin":"source_records"}', fetched_at, "legacy", SUMMARY_VERSION, evidence, pair,
        )
        if pair is not None:
            _observe_identity(db, result, pair, outcome)
