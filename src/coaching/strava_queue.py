"""Durable, observational fixed-window discovery and independent Strava acquisitions."""

import math
import re
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from .strava import DEFAULT_ATTEMPTS, RequestBudget, StravaError
from .strava_snapshots import append_fetch, fetch_time, metadata_bindings

STREAM_KEYS = (
    "time", "distance", "latlng", "altitude", "heartrate", "velocity_smooth", "cadence",
    "watts", "moving",
)
MAX_JOB_ATTEMPTS = 5
MAX_WINDOW_PAGES = 100
_SUMMARY_PROJECTION = "strava-projected-summary-v2"
# fromisoformat silently truncates excess fraction digits. Admit only exact UTC inputs.
_START_DATE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])"
)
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
            if not isinstance(start, str) or not _START_DATE.fullmatch(start):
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
    return sport, start, distance, payload.get("elapsed_time") or None


def _window(store, after, before, per_page, lane, *, reconcile=False):
    with store.connection() as db:
        if lane == "scheduled":
            previous = db.execute(
                "SELECT * FROM strava_discovery WHERE lane=? ORDER BY id DESC LIMIT 1", (lane,)
            ).fetchone()
            if previous and previous["state"] == "partial":
                return previous, True
        previous = db.execute(
            """SELECT * FROM strava_discovery WHERE lane=? AND after_epoch=? AND before_epoch=?
                   AND (per_page=? OR ?) ORDER BY id DESC LIMIT 1""",
            (lane, after, before, per_page, reconcile),
        ).fetchone()
        if not reconcile and previous and previous["state"] != "ended":
            return previous, True
        created = db.execute(
            """INSERT INTO strava_discovery(lane, after_epoch, before_epoch, per_page,
                                            is_reconciliation, reconciles_window_id)
               VALUES (?, ?, ?, ?, ?, ?) RETURNING *""",
            (lane, after, before, per_page, reconcile,
             previous["id"] if reconcile and previous else None),
        ).fetchone()
        return created, False


def _save_page(store, window, payload, now):
    fetched_at = fetch_time()
    per_page = window["per_page"]
    if not isinstance(payload, list) or len(payload) > per_page:
        raise _invalid()
    decoded = []
    previous_start = window["last_start_epoch"]
    reversal = False
    for activity in payload:
        identifier = _identity(activity)
        sport, start, distance, elapsed = _fields(activity)
        end = None
        if start is not None:
            epoch = start.timestamp()
            if not window["after_epoch"] <= epoch <= window["before_epoch"]:
                raise _invalid("activity_outside_window")
            reversal |= previous_start is not None and epoch > previous_start
            previous_start = epoch
            if elapsed is not None:
                try:
                    end = (start + timedelta(seconds=elapsed)).isoformat()
                except OverflowError:
                    pass  # Elapsed is still valid even if the derived end is unrepresentable.
            start = start.isoformat()
        decoded.append((identifier, sport, start, distance, elapsed, end, activity))
    with store.connection() as db:
        db.execute("BEGIN")
        repeated = False
        for identifier, sport, start, distance, elapsed, end, activity in decoded:
            provenance = {"origin": "strava_queue"}
            if end is not None:
                provenance["ended_at_utc"] = "derived_from_start_date_plus_elapsed_time"
            source = store.upsert_source(
                "strava", identifier, activity, sport=sport, started_at_utc=start,
                distance_m=distance, elapsed_seconds=elapsed, ended_at_utc=end,
                projection_version=_SUMMARY_PROJECTION, provenance=provenance, connection=db,
            )
            acquisition = db.execute(
                """SELECT acquisition_id FROM current_components
                   WHERE source_record_id=? AND component='summary'""", (source,),
            ).fetchone()[0]
            append_fetch(db, source, "summary", acquisition, identifier, activity, fetched_at,
                         started_at=start, window=window["id"])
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


def _due_job(store, now, selection):
    clause, params = selection_filter(selection)
    with store.connection() as db:
        return db.execute(
            f"""SELECT j.*, s.provider, s.external_id FROM strava_component_jobs j
                JOIN source_records s ON s.id=j.source_id
                WHERE j.state IN ('pending', 'retry') AND j.due_at<=? {clause}
                ORDER BY j.due_at, j.source_id, j.component LIMIT 1""", (now, *params),
        ).fetchone()


def selection_filter(selection):
    if selection is None:
        return "", ()
    sources, components = selection
    return (
        f"AND j.source_id IN ({','.join('?' for _ in sources)}) "
        f"AND j.component IN ({','.join('?' for _ in components)})", (*sources, *components),
    )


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
        return 'exhausted', None
    reserved = False
    reason = None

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
        start = None
        bindings = (None, None)
        if component == "detail":
            payload = client.activity(identifier)
            fetched_at = fetch_time()
            if _identity(payload) != identifier:
                raise _invalid("detail_identity_mismatch")
            _, start, _, _ = _fields(payload)
            provenance = {}
        else:
            with store.connection() as db:
                bindings = metadata_bindings(db, job["source_id"])
            payload = client.streams(identifier, list(STREAM_KEYS))
            fetched_at = fetch_time()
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
                fetched_at=fetched_at, promote=False, connection=db,
            )
            good = state == "completed"
            append_fetch(
                db, job["source_id"], component, result.acquisition_id, identifier, payload,
                fetched_at, started_at=start.isoformat() if start is not None else None,
                bindings=bindings, good=good, action=job["maintenance_action"],
            )
            acquisition = result.acquisition_id if good or job["acquisition_id"] is None else None
            _update_job(db, job, state, reason, attempts, due, acquisition)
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
                return 'sample_budget_deferred', None
            # A budget stop at the refresh boundary still isn't a provider failure.
            failure = exc.reason if (
                exc.reason in PROVIDER_STOPS
                or (exc.during_token_refresh and exc.reason not in GLOBAL_STOPS)
            ) else None
            result = 'interrupted_failure' if exc.observed_failure else 'stopped'
            return result, _DrainStop(exc.reason, failure)
        if exc.reason in {"transport_error", "provider_error"}:
            state = "retry" if attempts < MAX_JOB_ATTEMPTS else "exhausted"
        else:
            state = "blocked"
        with store.connection() as db:
            _update_job(db, job, state, exc.reason, attempts, due)
    finally:
        client.before_get = None
    if state == 'completed' and client.observed_retryable_failure:
        return 'completed_after_failure', None
    return reason if state == 'completed' and reason else state, None


def _drain(client, store, ceiling, selection=None, *, results):
    client.attempt_ceiling = ceiling
    try:
        # Keep local-only transitions bounded even if malformed rows require no HTTP.
        for _ in range(client.budget.limit):
            job = _due_job(store, time.time(), selection)
            if job is None:
                return None
            outcome, stop = _acquire(client, store, job)
            if stop is None or stop.reason != 'request_reserve' or outcome != 'stopped':
                results[outcome] += 1
            if stop:
                return stop
        return _DrainStop("local_job_limit") if _due_job(store, time.time(), selection) else None
    finally:
        client.attempt_ceiling = None


def _queue_status(store):
    with store.connection() as db:
        return [dict(row) for row in db.execute(
            """SELECT component, state, reason, maintenance_action, count(*) AS count,
                      sum(state IN ('pending', 'retry') AND due_at<=?) AS due
               FROM strava_component_jobs GROUP BY component, state, reason, maintenance_action
               ORDER BY component, state, reason, maintenance_action""", (time.time(),),
        )]


def run_queue(client, store, **options):
    """Run acquisition under the caller's lock, then drain provider-free work."""
    from .match_work import after_acquisition
    from .sync_outcome import qualify

    report = None
    try:
        report = _run_acquisition(client, store, **options)
    finally:
        local = after_acquisition(store)
    if local and not options.get('scheduled'):
        from .auto_link import after_sync

        local['automatic_linking'] = after_sync(store, local['matching'],
                                                qualify([('strava', 'ok', report)]))
    return {**report, **local}


def _run_acquisition(client, store, *, window_bounds, per_page, max_pages, scheduled=False,
              max_requests=DEFAULT_ATTEMPTS, reconcile=False, selection=None):
    """Run under a caller-held writer lock. A missing window means drain only."""
    budget = RequestBudget(max_requests)
    with client.managed(store, budget):
        stop = None
        provider_failure = None
        drain_interrupted = False
        window = None
        persisted = pages = 0
        resumed = False
        first, second = Counter(), Counter()
        if window_bounds is not None:
            lane = "scheduled" if scheduled else "manual"
            window, resumed = _window(store, *window_bounds, per_page, lane, reconcile=reconcile)
            if window["state"] == "partial":
                drained = _drain(client, store, math.ceil(budget.limit / 2), results=first)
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
            drained = _drain(client, store, budget.limit, selection, results=second)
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
                "is_reconciliation": bool(window["is_reconciliation"]),
                "reconciles_window_id": window["reconciles_window_id"],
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
            "invocation": {
                "window_id": coverage.get("window_id"),
                "bounds": coverage.get("requested_bounds"),
                "resumed": resumed, "pages_committed": pages,
                "before_discovery": dict(sorted(first.items())),
                "after_discovery": dict(sorted(second.items())),
                "before_discovery_attempted": sum(first.values()),
                "after_discovery_attempted": sum(second.values()),
            },
            "queue": _queue_status(store), "stop_reason": stop,
            "provider_failure": stop if stop in PROVIDER_STOPS else provider_failure,
            "cooldown_until": cooldown if cooldown > time.time() else None,
            "budget": {"attempts": budget.attempts, "limit": budget.limit,
                       "bytes_read": budget.bytes_read, "samples": budget.samples},
        }
