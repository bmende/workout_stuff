"""Durable, observational fixed-window discovery and independent Strava acquisitions."""

import math
import time
from dataclasses import dataclass
from datetime import UTC, datetime

from .strava import DEFAULT_ATTEMPTS, RequestBudget, StravaError

STREAM_KEYS = (
    "time", "distance", "latlng", "altitude", "heartrate", "velocity_smooth", "cadence",
    "watts", "moving",
)
MAX_JOB_ATTEMPTS = 5
MAX_WINDOW_PAGES = 100
PROVIDER_STOPS = {"authentication", "provider_cooldown"}
GLOBAL_STOPS = PROVIDER_STOPS | {
    "elapsed_budget", "byte_budget", "request_budget", "request_reserve",
}


@dataclass(frozen=True)
class _DrainStop:
    reason: str
    provider_failure: str | None = None


def _invalid(reason="invalid_response"):
    return StravaError("Invalid Strava acquisition response", reason=reason)


def _numeric(value):
    return type(value) in (int, float) and -1e100 <= value <= 1e100


def _identity(payload):
    identifier = payload.get("id") if isinstance(payload, dict) else None
    if type(identifier) is not int or not 0 < identifier < 2**63:
        raise _invalid("invalid_activity_id")
    return str(identifier)


def _fields(payload):
    sport, start, distance = (payload.get(k) for k in ("sport_type", "start_date", "distance"))
    if sport is not None and (not isinstance(sport, str) or not sport.isascii()
                              or not sport.isalnum() or len(sport) > 64):
        raise _invalid()
    if start is not None:
        try:
            if not isinstance(start, str) or len(start) > 40:
                raise ValueError
            parsed = datetime.fromisoformat(start)
            if parsed.utcoffset() is None:
                raise ValueError
            start = parsed.astimezone(UTC)
        except (ValueError, OverflowError):
            raise _invalid() from None
    if distance is not None and (not _numeric(distance) or distance < 0):
        raise _invalid()
    for key in ("elapsed_time", "moving_time"):
        if key in payload and (type(payload[key]) is not int or not 0 <= payload[key] < 2**63):
            raise _invalid()
    return sport, start, distance


def _window(store, after, before, per_page, lane):
    with store.connection() as db:
        if lane == "scheduled":
            previous = db.execute(
                "SELECT * FROM strava_discovery WHERE lane=? ORDER BY id DESC LIMIT 1", (lane,)
            ).fetchone()
            if previous and previous["state"] == "partial":
                return previous
        previous = db.execute(
            """SELECT * FROM strava_discovery WHERE lane=? AND after_epoch=? AND before_epoch=?
                   AND per_page=? ORDER BY id DESC LIMIT 1""",
            (lane, after, before, per_page),
        ).fetchone()
        if previous and previous["state"] != "ended":
            return previous
        return db.execute(
            """INSERT INTO strava_discovery(lane, after_epoch, before_epoch, per_page)
               VALUES (?, ?, ?, ?) RETURNING *""", (lane, after, before, per_page),
        ).fetchone()


def _save_page(store, window, payload, now):
    per_page = window["per_page"]
    if not isinstance(payload, list) or len(payload) > per_page:
        raise _invalid()
    decoded = []
    previous_start = window["last_start_epoch"]
    reversal = False
    for activity in payload:
        identifier = _identity(activity)
        sport, start, distance = _fields(activity)
        if start is not None:
            epoch = start.timestamp()
            if not window["after_epoch"] <= epoch <= window["before_epoch"]:
                raise _invalid("activity_outside_window")
            reversal |= previous_start is not None and epoch > previous_start
            previous_start = epoch
            start = start.isoformat()
        decoded.append((identifier, sport, start, distance, activity))
    with store.connection() as db:
        db.execute("BEGIN")
        repeated = False
        for identifier, sport, start, distance, activity in decoded:
            source = store.upsert_source(
                "strava", identifier, activity, sport=sport, started_at_utc=start,
                distance_m=distance, connection=db,
            )
            seen = db.execute(
                "INSERT OR IGNORE INTO strava_discovery_seen VALUES (?, ?)", (window["id"], source)
            )
            repeated |= seen.rowcount == 0
            db.executemany(
                """INSERT OR IGNORE INTO strava_component_jobs(source_id, component, due_at)
                   VALUES (?, ?, ?)""", ((source, kind, now) for kind in ("detail", "streams")),
            )
        page = window["next_page"]
        if repeated:
            state, reason = "blocked", "offset_overlap_or_nonprogress"
        elif reversal:
            state, reason = "blocked", "offset_timestamp_reversal"
        elif len(payload) < per_page:
            state, reason = "ended", "short_page"
        elif page >= MAX_WINDOW_PAGES:
            state, reason = "blocked", "window_page_limit"
        else:
            state, reason = "partial", "full_page"
        return db.execute(
            """UPDATE strava_discovery SET next_page=?, state=?, reason=?, last_start_epoch=?
               WHERE id=? RETURNING *""",
            (page if state == "blocked" else page + 1, state, reason,
             window["last_start_epoch"] if state == "blocked" else previous_start, window["id"]),
        ).fetchone()


def _stream_provenance(payload, budget):
    if not isinstance(payload, dict) or not payload.keys() <= set(STREAM_KEYS):
        raise _invalid("invalid_streams")
    absent = set(STREAM_KEYS) - payload.keys()
    samples = 0
    for key, stream in payload.items():
        if not isinstance(stream, dict) or ("type" in stream and stream["type"] != key):
            raise _invalid("invalid_streams")
        data = stream.get("data")
        if not isinstance(data, list):
            raise _invalid("invalid_streams")
        if "series_type" in stream and stream["series_type"] not in ("time", "distance"):
            raise _invalid("invalid_streams")
        if "resolution" in stream and stream["resolution"] not in ("low", "medium", "high"):
            raise _invalid("invalid_streams")
        if "original_size" in stream and (
            type(stream["original_size"]) is not int or stream["original_size"] < len(data)
        ):
            raise _invalid("invalid_streams")
        samples += len(data)
    budget.add_samples(samples)
    for key, stream in payload.items():
        data = stream["data"]
        if not data:
            absent.add(key)
        for value in data:
            if key == "latlng":
                valid = (
                    isinstance(value, list) and len(value) == 2 and all(map(_numeric, value))
                    and abs(value[0]) <= 90 and abs(value[1]) <= 180
                )
            elif key == "moving":
                valid = type(value) is bool
            else:
                valid = _numeric(value)
            if not valid:
                raise _invalid("invalid_streams")
    budget.remaining_time()
    return {
        "requested_fields": list(STREAM_KEYS),
        "missing_or_empty_fields": sorted(absent),
        "coherence": "not_evaluated",
    }


def _due_job(store, now):
    with store.connection() as db:
        return db.execute(
            """SELECT j.*, s.provider, s.external_id FROM strava_component_jobs j
               JOIN source_records s ON s.id=j.source_id
               WHERE j.state IN ('pending', 'retry') AND j.due_at<=?
               ORDER BY j.due_at, j.source_id, j.component LIMIT 1""", (now,),
        ).fetchone()


def _update_job(db, job, state, reason, attempts, due_at, acquisition=None):
    db.execute(
        """UPDATE strava_component_jobs SET state=?, reason=?, attempts=?, due_at=?,
               acquisition_id=COALESCE(?, acquisition_id) WHERE source_id=? AND component=?""",
        (state, reason, attempts, due_at, acquisition, job["source_id"], job["component"]),
    )


def _acquire(client, store, job):
    component, identifier = job["component"], job["external_id"]
    attempts = job["attempts"]
    now = time.time()
    due = now + min(300 * 2**min(attempts, 5), 3600)
    if attempts >= MAX_JOB_ATTEMPTS:
        with store.connection() as db:
            _update_job(db, job, "exhausted", "interrupted", attempts, due)
        return None
    reserved = False

    def reserve():
        nonlocal reserved, attempts
        if not reserved:
            with store.connection() as db:
                _update_job(db, job, "retry", "interrupted", attempts + 1, due)
            attempts += 1
            reserved = True

    client.before_get = reserve
    try:
        if (
            job["provider"] != "strava" or not identifier.isascii() or not identifier.isdecimal()
            or not 1 <= len(identifier) <= 19 or _identity({"id": int(identifier)}) != identifier
        ):
            raise _invalid("invalid_activity_id")
        if component == "detail":
            payload = client.activity(identifier)
            if _identity(payload) != identifier:
                raise _invalid("detail_identity_mismatch")
            _fields(payload)
            provenance = {}
        else:
            payload = client.streams(identifier, list(STREAM_KEYS))
            provenance = _stream_provenance(payload, client.budget)
        state = "completed"
        reason = None
        if component == "streams":
            missing = len(provenance["missing_or_empty_fields"])
            if missing == len(STREAM_KEYS):
                state, reason = "unavailable", "no_requested_stream_samples"
            elif missing:
                reason = "some_requested_streams_missing"
        with store.connection() as db:
            result = store.record_acquisition(
                job["source_id"], component, payload, matching_inputs={},
                parser_version="strava-queue-v1", normalizer_version="raw-only-v1",
                provenance={"origin": "strava_queue", **provenance},
                promote=False, connection=db,
            )
            _update_job(db, job, state, reason, attempts, due, result.acquisition_id)
    except StravaError as exc:
        if exc.reason in GLOBAL_STOPS or exc.reason == "sample_budget" or exc.during_token_refresh:
            if reserved:
                with store.connection() as db:
                    if exc.observed_failure:
                        state = "retry" if attempts < MAX_JOB_ATTEMPTS else "exhausted"
                        _update_job(db, job, state, exc.observed_failure, attempts, due)
                    else:
                        # Auth/cooldown alone isn't an activity failure. A response that
                        # fits only in a fresh sample budget should yield to other jobs.
                        next_due = due if exc.reason == "sample_budget" else job["due_at"]
                        _update_job(db, job, "retry", exc.reason, job["attempts"], next_due)
            if exc.reason == "sample_budget":
                return None
            # A budget stop at the refresh boundary still isn't a provider failure.
            failure = exc.reason if (
                exc.reason in PROVIDER_STOPS
                or (exc.during_token_refresh and exc.reason not in GLOBAL_STOPS)
            ) else None
            return _DrainStop(exc.reason, failure)
        if exc.reason in {"transport_error", "provider_error"}:
            state = "retry" if attempts < MAX_JOB_ATTEMPTS else "exhausted"
        else:
            state = "blocked"
        with store.connection() as db:
            _update_job(db, job, state, exc.reason, attempts, due)
    finally:
        client.before_get = None
    return None


def _drain(client, store, ceiling):
    client.attempt_ceiling = ceiling
    try:
        # Keep local-only transitions bounded even if malformed rows require no HTTP.
        for _ in range(client.budget.limit):
            job = _due_job(store, time.time())
            if job is None:
                return None
            stop = _acquire(client, store, job)
            if stop:
                return stop
        return _DrainStop("local_job_limit") if _due_job(store, time.time()) else None
    finally:
        client.attempt_ceiling = None


def _queue_status(store):
    with store.connection() as db:
        return [dict(row) for row in db.execute(
            """SELECT component, state, reason, count(*) AS count,
                      sum(state IN ('pending', 'retry') AND due_at<=?) AS due
               FROM strava_component_jobs GROUP BY component, state, reason
               ORDER BY component, state, reason""", (time.time(),),
        )]


def run_queue(client, store, *, window_bounds, per_page, max_pages, scheduled=False,
              max_requests=DEFAULT_ATTEMPTS):
    """Run under a caller-held writer lock. A missing window means drain only."""
    budget = RequestBudget(max_requests)
    with client.managed(store, budget):
        stop = None
        provider_failure = None
        drain_interrupted = False
        window = None
        persisted = pages = 0
        if window_bounds is not None:
            lane = "scheduled" if scheduled else "manual"
            window = _window(store, *window_bounds, per_page, lane)
            if window["state"] == "partial":
                drained = _drain(client, store, math.ceil(budget.limit / 2))
                if drained is not None:
                    stop = drained.reason if drained.reason != "request_reserve" else None
                    provider_failure = drained.provider_failure
                    drain_interrupted = provider_failure is not None
                for _ in range(max_pages):
                    if provider_failure or stop in GLOBAL_STOPS or window["state"] != "partial":
                        break
                    try:
                        payload = client.activity_page(
                            after=window["after_epoch"], before=window["before_epoch"],
                            per_page=window["per_page"], page=window["next_page"],
                        )
                        window = _save_page(store, window, payload, time.time())
                    except StravaError as exc:
                        stop = exc.reason
                        provider_failure = exc.observed_failure or (
                            stop if stop not in GLOBAL_STOPS or stop in PROVIDER_STOPS else None
                        )
                        break
                    pages += 1
                    persisted += len(payload)
                if window["state"] == "partial":
                    with store.connection() as db:
                        window = db.execute(
                            "UPDATE strava_discovery SET reason=? WHERE id=? RETURNING *",
                            (stop or "page_cap", window["id"]),
                        ).fetchone()
        if stop not in GLOBAL_STOPS and not drain_interrupted:
            drained = _drain(client, store, budget.limit)
            if drained is not None:
                stop = drained.reason
                provider_failure = drained.provider_failure or provider_failure
        cooldown = client.cooldown_until()
        if cooldown > time.time():
            stop = "provider_cooldown"
        coverage = {"state": "not_requested"}
        if window is not None:
            coverage = {
                "window_id": window["id"],
                "requested_bounds": {
                    "after": window["after_epoch"], "before": window["before_epoch"],
                },
                "page_size": window["per_page"], "pages_committed": pages,
                "next_page": window["next_page"] if window["state"] == "partial" else None,
                "state": window["state"], "reason": window["reason"],
                "limitations": ["observational_offset_paging", "scope_and_boundaries_unverified",
                                "not_exhaustive_or_snapshot"],
            }
        return {
            "provider": "strava", "persisted": persisted, "coverage": coverage,
            "queue": _queue_status(store), "stop_reason": stop,
            "provider_failure": stop if stop in PROVIDER_STOPS else provider_failure,
            "cooldown_until": cooldown if cooldown > time.time() else None,
            "budget": {"attempts": budget.attempts, "limit": budget.limit,
                       "bytes_read": budget.bytes_read, "samples": budget.samples},
        }
