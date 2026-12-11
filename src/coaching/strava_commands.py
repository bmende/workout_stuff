"""Bounded, JSON-ready read and explicit persistence services for Strava.

Every provider call can refresh and rotate the local token. Therefore every
public function requires a caller-supplied shared writer-lock context-manager
factory. Raw query functions do not retain provider payloads; ``sync_strava``
persists discovery, acquisitions and queue state.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime
from itertools import islice
from typing import Any

from .strava import DEFAULT_ATTEMPTS, MAX_ATTEMPTS, StravaClient, StravaError
from .strava_queue import STREAM_KEYS, run_queue, selection_filter

MAX_MAINTENANCE_SOURCES = 20

MAX_DAYS = 31
MAX_PAGES = 5
MAX_PER_PAGE = 50
MAX_STREAM_KEYS = len(STREAM_KEYS)
DEFAULT_STREAM_KEYS = ("time", "latlng", "distance", "altitude", "heartrate", "watts")


class StravaCommandError(ValueError):
    """Raised when a command request is outside the deliberately small bounds."""


def _epoch(value: int | datetime | None, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise StravaCommandError(f"{name} must be an epoch second or UTC datetime")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise StravaCommandError(f"{name} datetime must include a UTC offset")
        return int(value.astimezone(UTC).timestamp())
    if isinstance(value, int):
        return value
    raise StravaCommandError(f"{name} must be an epoch second or UTC datetime")


def _query_bounds(
    after: int | datetime | None, before: int | datetime | None
) -> tuple[int | None, int | None]:
    after_epoch = _epoch(after, "after")
    before_epoch = _epoch(before, "before")
    if any(bound is not None and bound < 0 for bound in (after_epoch, before_epoch)):
        raise StravaCommandError("date bounds must be non-negative")
    if after_epoch is not None and before_epoch is not None and after_epoch >= before_epoch:
        raise StravaCommandError("after must be earlier than before")
    return after_epoch, before_epoch


def _window(after: int | datetime | None, before: int | datetime | None) -> tuple[int, int]:
    before_epoch = _epoch(before, "before")
    after_epoch = _epoch(after, "after")
    if before_epoch is None:
        before_epoch = int(datetime.now(UTC).timestamp())
    if after_epoch is None:
        after_epoch = before_epoch - MAX_DAYS * 24 * 60 * 60
    if not 0 <= after_epoch < before_epoch:
        raise StravaCommandError("after must be earlier than before and both must be non-negative")
    if before_epoch - after_epoch > MAX_DAYS * 24 * 60 * 60:
        raise StravaCommandError(f"date window must not exceed {MAX_DAYS} days")
    return after_epoch, before_epoch


def _activity_id(activity_id: str | int) -> str:
    result = str(activity_id)
    if not result.isdecimal() or int(result) <= 0:
        raise StravaCommandError("activity_id must be a positive numeric identifier")
    return result


def _require_lock(lock: Callable[[], Any] | None) -> Callable[[], Any]:
    if lock is None:
        raise StravaCommandError("Strava calls require the caller's shared writer lock")
    return lock


def _provenance(kind: str, activity_id: str | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {
        "provider": "strava",
        "endpoint": kind,
        "persisted": False,
        "units": {"distance": "m", "elapsed_time": "s", "moving_time": "s"},
        "absent_fields": [],
    }
    if activity_id is not None:
        result["activity_id"] = activity_id
    return result


def _list_unlocked(
    client: StravaClient,
    *,
    after: int | None,
    before: int | None,
    per_page: int,
    max_pages: int,
    total_limit: int | None = None,
) -> dict[str, Any]:
    if total_limit is not None and not 1 <= total_limit <= MAX_PER_PAGE:
        raise StravaCommandError(f"limit must be between 1 and {MAX_PER_PAGE}")
    if not 1 <= per_page <= MAX_PER_PAGE:
        raise StravaCommandError(f"per_page must be between 1 and {MAX_PER_PAGE}")
    if not 1 <= max_pages <= MAX_PAGES:
        raise StravaCommandError(f"max_pages must be between 1 and {MAX_PAGES}")
    if total_limit is not None:
        per_page = min(per_page, total_limit)
        # Keep the page size fixed so the final page uses the right offset.
        max_pages = min(max_pages, (total_limit + per_page - 1) // per_page)
    item_limit = per_page * max_pages
    if total_limit is not None:
        item_limit = min(item_limit, total_limit)
    activities = client.list_activities(
        after=after, before=before, per_page=per_page, max_pages=max_pages
    )
    if not all(isinstance(activity, dict) for activity in activities):
        raise StravaError("Strava activities response contains a non-object")
    # A full final page may hide more results; slicing definitely hides some.
    truncated = len(activities) >= per_page * max_pages or len(activities) > item_limit
    return {
        "activities": activities if total_limit is None else activities[:item_limit],
        "provenance": {
            **_provenance("/athlete/activities"),
            "date_window": {"after": after, "before": before},
            "page_limit": max_pages,
            "item_limit": item_limit,
            "truncated": truncated,
        },
    }


def list_strava_activities(
    client: StravaClient,
    *,
    after: int | datetime | None = None,
    before: int | datetime | None = None,
    per_page: int = 20,
    max_pages: int = 1,
    total_limit: int | None = None,
    lock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Fetch a capped list with optional date bounds, without retaining provider payloads."""
    after_epoch, before_epoch = _query_bounds(after, before)
    with _require_lock(lock)():
        return _list_unlocked(
            client,
            after=after_epoch,
            before=before_epoch,
            per_page=per_page,
            max_pages=max_pages,
            total_limit=total_limit,
        )


def get_strava_activity(
    client: StravaClient, activity_id: str | int, *, lock: Callable[[], Any] | None = None
) -> dict[str, Any]:
    """Fetch one activity detail without retaining its provider payload."""
    identifier = _activity_id(activity_id)
    with _require_lock(lock)():
        activity = client.activity(identifier)
    if not isinstance(activity, dict):
        raise StravaError("Strava activity response is not an object")
    absent = sorted(field for field in ("description", "gear", "map") if field not in activity)
    return {
        "activity": activity,
        "provenance": {
            **_provenance(f"/activities/{identifier}", identifier),
            "absent_fields": absent,
        },
    }


def get_strava_streams(
    client: StravaClient,
    activity_id: str | int,
    keys: tuple[str, ...] = DEFAULT_STREAM_KEYS,
    *,
    lock: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Fetch a small selected stream set without retaining its provider payload."""
    identifier = _activity_id(activity_id)
    requested = tuple(dict.fromkeys(keys))
    if (
        not requested
        or len(requested) > MAX_STREAM_KEYS
        or any(not key.isidentifier() for key in requested)
    ):
        raise StravaCommandError(f"request between 1 and {MAX_STREAM_KEYS} simple stream keys")
    with _require_lock(lock)():
        streams = client.streams(identifier, list(requested))
    if isinstance(streams, dict):
        normalized = []
        for key, stream in streams.items():
            if not isinstance(stream, dict) or stream.get("type", key) != key:
                raise StravaError("Strava keyed stream metadata is invalid")
            normalized.append({**stream, "type": key})
        streams = normalized
    if not isinstance(streams, list) or not all(isinstance(stream, dict) for stream in streams):
        raise StravaError("Strava streams response is not a list of objects")
    returned = {str(stream.get("type")) for stream in streams if stream.get("type")}
    units = {
        "time": "s",
        "distance": "m",
        "altitude": "m",
        "heartrate": "bpm",
        "watts": "W",
        "latlng": "degrees",
    }
    return {
        "streams": streams,
        "provenance": {
            **_provenance(f"/activities/{identifier}/streams", identifier),
            "requested_fields": list(requested),
            "absent_fields": sorted(set(requested) - returned),
            "units": {key: units[key] for key in requested if key in units},
        },
    }


def sync_strava(
    client: StravaClient,
    store: Any,
    *,
    after: int | datetime | None = None,
    before: int | datetime | None = None,
    per_page: int = 20,
    max_pages: int = 1,
    lock: Callable[[], Any] | None = None,
    drain_only: bool = False,
    scheduled: bool = False,
    max_requests: int = DEFAULT_ATTEMPTS,
    reconcile: bool = False,
) -> dict[str, Any]:
    """Discover and drain; explicit reconciliation starts a fresh manual traversal."""
    if reconcile and (after is None or before is None or scheduled or drain_only):
        raise StravaCommandError("reconciliation requires an explicit manual date window")
    if type(per_page) is not int or not 1 <= per_page <= MAX_PER_PAGE:
        raise StravaCommandError(f"per_page must be between 1 and {MAX_PER_PAGE}")
    if type(max_pages) is not int or not 1 <= max_pages <= MAX_PAGES:
        raise StravaCommandError(f"max_pages must be between 1 and {MAX_PAGES}")
    if type(max_requests) is not int or not 1 <= max_requests <= MAX_ATTEMPTS:
        raise StravaCommandError(f"max_requests must be between 1 and {MAX_ATTEMPTS}")
    if drain_only and (after is not None or before is not None):
        raise StravaCommandError("drain-only does not accept date bounds")
    bounds = None if drain_only else _window(after, before)
    with _require_lock(lock)():
        return run_queue(
            client, store, window_bounds=bounds, per_page=per_page, max_pages=max_pages,
            scheduled=scheduled, max_requests=max_requests, reconcile=reconcile,
        )


def _selection(source_ids, components):
    sources = tuple(islice(source_ids, MAX_MAINTENANCE_SOURCES + 1))
    kinds = tuple(islice(components, 3))
    if not 1 <= len(sources) <= MAX_MAINTENANCE_SOURCES or any(
        type(i) is not int or not 0 < i < 2**63 for i in sources
    ) or len(set(sources)) != len(sources):
        raise StravaCommandError("select 1–20 distinct positive local source IDs")
    if not 1 <= len(kinds) <= 2 or any(
        k not in ("detail", "streams") for k in kinds
    ) or len(set(kinds)) != len(kinds):
        raise StravaCommandError("select detail, streams, or both without duplicates")
    return sources, kinds


def _requeue(store, selection, action):
    clause, params = selection_filter(selection)
    allowed = {"completed"} if action == "refresh" else {"blocked", "exhausted", "unavailable"}
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        jobs = db.execute(
            f"""SELECT j.source_id, j.component, j.state FROM strava_component_jobs j
                JOIN source_records s ON s.id=j.source_id WHERE s.provider='strava' {clause}""",
            params,
        ).fetchall()
        if len(jobs) != len(selection[0]) * len(selection[1]):
            raise StravaCommandError("selection includes an unknown or non-queued Strava source")
        if any(j["state"] not in allowed for j in jobs):
            raise StravaCommandError(f"selection includes a component not eligible for {action}")
        db.execute(
            f"""UPDATE strava_component_jobs AS j SET state='pending', attempts=0, due_at=?,
                 reason=NULL, maintenance_action=? WHERE 1=1 {clause}""",
            (time.time(), action, *params),
        )


def _selected_status(store, selection, action):
    clause, params = selection_filter(selection)
    with store.connection() as db:
        jobs = [dict(row) for row in db.execute(
            f"""SELECT j.source_id, j.component, j.state, j.reason, j.attempts, j.due_at,
                       j.acquisition_id AS retained_acquisition_id,
                       g.fetch_id AS last_good_fetch_id, x.id AS coherent_snapshot_id
                FROM strava_component_jobs j
                LEFT JOIN strava_last_good_fetches g USING (source_id, component)
                LEFT JOIN strava_current_coherent_snapshots x USING (source_id)
                WHERE 1=1 {clause} ORDER BY j.source_id, j.component""", params,
        )]
    return {"action": action, "components": jobs}


def reset_strava_components(store, *, source_ids, components, lock=None):
    """Reset selected terminal failures locally, without credentials or provider requests."""
    selection = _selection(source_ids, components)
    with _require_lock(lock)():
        _requeue(store, selection, "reset")
        return _selected_status(store, selection, "reset")


def refresh_strava_components(client, store, *, source_ids, components, lock=None,
                              max_requests=DEFAULT_ATTEMPTS):
    """Requeue selected completed jobs and spend this invocation only on those jobs."""
    selection = _selection(source_ids, components)
    if type(max_requests) is not int or not 1 <= max_requests <= MAX_ATTEMPTS:
        raise StravaCommandError(f"max_requests must be between 1 and {MAX_ATTEMPTS}")
    with _require_lock(lock)():
        _requeue(store, selection, "refresh")
        report = run_queue(client, store, window_bounds=None, per_page=1, max_pages=1,
                           max_requests=max_requests, selection=selection)
        return {**report, **_selected_status(store, selection, "refresh")}
