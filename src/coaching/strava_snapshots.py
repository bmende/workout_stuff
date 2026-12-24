"""Anchor-bound raw Strava inputs, not normalized or approved matching evidence."""

import json
from datetime import UTC, datetime
from hashlib import sha256

from .acquisition_storage import json_text
from .normalized_evidence import EvidenceError, _end, _stream, _utc
from .sqlite_ids import next_positive_rowid_sql

MAX_JSON_BYTES = 16_000_000  # Per stored Strava component.


def fetch_time():
    return datetime.now(UTC).isoformat()


def _digest(value):
    return sha256(json_text(value).encode()).hexdigest()


def last_good(db, source_id, component):
    return db.execute(
        """SELECT f.* FROM strava_last_good_fetches g JOIN strava_fetches f ON f.id=g.fetch_id
           WHERE g.source_id=? AND g.component=?""", (source_id, component),
    ).fetchone()


def metadata_bindings(db, source_id):
    return tuple(last_good(db, source_id, k) for k in ("summary", "detail"))


def _time_end(payload):
    stream = payload.get("time", {})
    # Keep legacy absent-field compatibility for raw snapshots only. Normalization
    # and retained replay require an explicitly recognized basis.
    if not isinstance(stream, dict):
        return None
    if "series_type" in stream and stream["series_type"] not in ("time", "distance"):
        return None
    data = stream.get("data")
    if stream.get("type", "time") != "time" or stream.get("units", "s") != "s":
        return None
    if not isinstance(data, list):
        return None
    # The sampling basis does not change the units of TimeStream.data (seconds).
    previous = -1
    for seconds in data:
        if type(seconds) is not int or not previous < seconds < 2**63:
            return None
        previous = seconds
    return previous if previous >= 0 else None


def append_fetch(db, source, component, acquisition, identifier, payload, fetched_at, *,
                 started_at=None, bindings=(None, None), good=True, window=None, action=None):
    anchor = generation = time_end = None
    if component == "streams":
        time_end = _time_end(payload)
        # Hash only possible matching inputs, without assuming the series align. These
        # are acquisition-input digests; normalized matching digests are a later layer.
        evidence = {
            k: {field: v for field, v in payload[k].items()
                if field in {"data", "series_type", "resolution", "original_size"}}
            for k in ("time", "distance", "heartrate", "moving") if k in payload
        }
    else:
        elapsed = payload.get("elapsed_time")
        anchor = json_text([identifier, started_at, elapsed])
        previous = last_good(db, source, component)
        generation = (previous["anchor_generation"] + (previous["anchor_json"] != anchor)
                      if previous is not None else 1)
        distance = payload.get("distance")
        evidence = [identifier, started_at, elapsed, payload.get("sport_type"),
                    payload.get("moving_time"), float(distance) + 0.0 if distance is not None
                    else None]
    fetch = db.execute(
        f"""INSERT INTO strava_fetches(id, source_id, component, acquisition_id, fetched_at,
                   external_id, anchor_json, anchor_generation, evidence_sha256,
                   summary_fetch_id, detail_fetch_id, time_end_seconds, window_id,
                   maintenance_action)
            VALUES ({next_positive_rowid_sql('strava_fetches')},
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
        (source, component, acquisition, fetched_at, identifier, anchor, generation,
         _digest(evidence), *(b["id"] if b is not None else None for b in bindings),
         time_end, window, action),
    ).fetchone()[0]
    if good:
        db.execute(
            """INSERT INTO strava_last_good_fetches VALUES (?, ?, ?)
               ON CONFLICT(source_id, component) DO UPDATE SET fetch_id=excluded.fetch_id""",
            (source, component, fetch),
        )
        _snapshot(db, source)


def _object(text):
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except (ValueError, TypeError, RecursionError):
        pass
    raise EvidenceError("Invalid or oversized stored Strava evidence")


def _strava_inputs(db, source_id, fetch_ids):
    rows = db.execute(
        """SELECT f.id, f.component, f.external_id, f.anchor_json, a.id AS acquisition_id,
                  a.parser_version, a.raw_sha256, s.external_id AS source_external_id,
                  f.anchor_generation, f.summary_fetch_id, f.detail_fetch_id,
                  CASE WHEN length(CAST(a.raw_json AS BLOB)) <= ? THEN a.raw_json END AS payload
           FROM source_records s
           JOIN strava_fetches f ON f.source_id=s.id AND (
               (f.component='summary' AND f.id=?) OR
               (f.component='detail' AND f.id=?) OR
               (f.component='streams' AND f.id=?))
           JOIN component_acquisitions a ON a.id=f.acquisition_id
               AND a.source_record_id=s.id AND a.component=f.component
               AND a.status='success'
           WHERE s.id=? AND s.provider='strava'""",
        (MAX_JSON_BYTES, *fetch_ids, source_id),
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
    return payloads, refs, start, elapsed


def _verified_retained_endpoint(db, source, fetch_ids):
    payloads, _, start, elapsed = _strava_inputs(db, source, fetch_ids)
    streams = payloads["streams"]
    endpoint = _time_end(streams)
    if (endpoint is None or type(elapsed) is not int or not endpoint <= elapsed < 2**63
            or _end(start, elapsed) is None or _stream(streams, "time", set()) is None):
        return None
    return endpoint


RETAINED_TIME_VERSION = "strava-retained-time-v1"


def _snapshot(db, source, *, retained_endpoint=None):
    summary, detail = metadata_bindings(db, source)
    streams = last_good(db, source, "streams")
    if (summary is None or detail is None or streams is None
            or summary["anchor_json"] != detail["anchor_json"]):
        return
    time_end = streams["time_end_seconds"]
    if retained_endpoint is not None and time_end is not None:
        return
    identifier, start, elapsed = json.loads(summary["anchor_json"])
    if start is None or elapsed is None or streams["external_id"] != identifier:
        return
    for metadata in (summary, detail):
        bound = db.execute(
            """SELECT anchor_generation, anchor_json FROM strava_fetches
               WHERE id=? AND source_id=? AND component=?""",
            (streams[f"{metadata['component']}_fetch_id"], source, metadata["component"]),
        ).fetchone()
        if (bound is None or bound["anchor_generation"] != metadata["anchor_generation"]
                or bound["anchor_json"] != metadata["anchor_json"]):
            return
    inputs = (summary, detail, streams)
    fetch_ids = tuple(f["id"] for f in inputs)
    if time_end is None and retained_endpoint is None:
        if not db.execute("SELECT 1 FROM schema_migrations WHERE version=14").fetchone():
            return
        previous = db.execute(
            """SELECT derived_time_end_seconds FROM strava_coherent_snapshots
               WHERE source_id=? AND streams_fetch_id=? AND derivation_version=?
               ORDER BY id DESC LIMIT 1""", (source, streams["id"], RETAINED_TIME_VERSION),
        ).fetchone()
        if previous is None:
            return
        # A metadata refresh can carry forward only the same verified response.
        # Recheck the current acquisitions and original bindings before inserting.
        if not db.execute(
            """SELECT 1 FROM current_components WHERE source_record_id=? AND component='summary'
               AND acquisition_id=?""", (source, summary["acquisition_id"]),
        ).fetchone():
            return
        try:
            retained_endpoint = _verified_retained_endpoint(db, source, fetch_ids)
        except EvidenceError:
            return
        if retained_endpoint is None or retained_endpoint != previous[0]:
            return
    if (time_end if time_end is not None else retained_endpoint) > elapsed:
        return
    key = (source, *fetch_ids)
    derived_columns, derived_values, derived_params = "", "", ()
    if retained_endpoint is not None:
        derived_columns = ", derivation_version, derived_time_end_seconds"
        derived_values = ", ?, ?"
        derived_params = (RETAINED_TIME_VERSION, retained_endpoint)
    row = db.execute(
        f"""INSERT INTO strava_coherent_snapshots
                (id, source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id,
                 input_fingerprint{derived_columns})
            SELECT {next_positive_rowid_sql('strava_coherent_snapshots')},
                   ?, ?, ?, ?, ?{derived_values}
            WHERE NOT EXISTS (SELECT 1 FROM strava_coherent_snapshots
                              WHERE source_id=? AND summary_fetch_id=? AND detail_fetch_id=?
                                  AND streams_fetch_id=?) RETURNING id""",
        (*key, _digest(["strava-anchor-inputs-v1", *(f["evidence_sha256"] for f in inputs)]),
         *derived_params, *key),
    ).fetchone()
    return row[0] if row is not None else None


def current_strava_snapshot(store, source_id):
    """Return local immutable fetch IDs and input fingerprint, or None if not anchor-coherent.

    Consumers must validate and normalize series before using these inputs for matching.
    """
    with store.connection() as db:
        row = db.execute(
            """SELECT id, source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id,
                      input_fingerprint FROM strava_current_coherent_snapshots WHERE source_id=?""",
            (source_id,),
        ).fetchone()
        return dict(row) if row is not None else None