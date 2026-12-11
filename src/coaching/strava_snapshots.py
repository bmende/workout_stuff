"""Anchor-bound raw Strava inputs, not normalized or approved matching evidence."""

import json
from datetime import UTC, datetime
from hashlib import sha256

from .acquisition_storage import json_text
from .sqlite_ids import next_positive_rowid_sql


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
    if stream.get("series_type", "time") != "time":
        return None
    previous = -1
    for seconds in stream.get("data", []):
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


def _snapshot(db, source):
    summary, detail = metadata_bindings(db, source)
    streams = last_good(db, source, "streams")
    if (summary is None or detail is None or streams is None
            or summary["anchor_json"] != detail["anchor_json"]
            or streams["time_end_seconds"] is None):
        return
    identifier, start, elapsed = json.loads(summary["anchor_json"])
    if start is None or elapsed is None or streams["external_id"] != identifier:
        return
    if streams["time_end_seconds"] > elapsed:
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
    key = (source, *(f["id"] for f in inputs))
    db.execute(
        f"""INSERT INTO strava_coherent_snapshots
                (id, source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id,
                 input_fingerprint)
            SELECT {next_positive_rowid_sql('strava_coherent_snapshots')}, ?, ?, ?, ?, ?
            WHERE NOT EXISTS (SELECT 1 FROM strava_coherent_snapshots
                              WHERE source_id=? AND summary_fetch_id=? AND detail_fetch_id=?
                                  AND streams_fetch_id=?)""",
        (*key, _digest(["strava-anchor-inputs-v1", *(f["evidence_sha256"] for f in inputs)]), *key),
    )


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