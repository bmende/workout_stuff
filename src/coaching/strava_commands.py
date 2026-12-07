"""Bounded, JSON-ready read and explicit persistence services for Strava.

Every provider call can refresh and rotate the local token. Therefore every
public function requires a caller-supplied shared writer-lock context-manager
factory. Read functions do not retain provider payloads; only ``sync_strava``
persists summaries and sync state.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from .strava import StravaClient, StravaError

MAX_DAYS = 31
MAX_PAGES = 5
MAX_PER_PAGE = 50
MAX_STREAM_KEYS = 8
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
) -> dict[str, Any]:
    """Explicitly persist a finite list under the caller's shared writer lock.

    If the page cap may have cut off older activities, summaries are still
    idempotently saved but the incremental checkpoint is deliberately unchanged.
    The next explicit sync repeats the overlap rather than skipping unseen data.
    """
    persisted = 0
    with _require_lock(lock)():
        after_epoch, before_epoch = _window(after, before)
        listing = _list_unlocked(
            client, after=after_epoch, before=before_epoch, per_page=per_page, max_pages=max_pages
        )
        activities = listing["activities"]
        latest: int | None = None
        for activity in activities:
            identifier = activity.get("id")
            if identifier is None:
                raise StravaError("Strava activity has no id")
            store.upsert_source(
                "strava",
                str(identifier),
                activity,
                sport=activity.get("sport_type"),
                started_at_utc=activity.get("start_date"),
                distance_m=activity.get("distance"),
            )
            start = activity.get("start_date")
            if isinstance(start, str):
                try:
                    epoch = int(datetime.fromisoformat(start.replace("Z", "+00:00")).timestamp())
                except ValueError:
                    continue
                latest = epoch if latest is None else max(latest, epoch)
            persisted += 1
        truncated = listing["provenance"]["truncated"]
        if latest is not None and not truncated:
            store.set_state("strava_sync", {"after": max(0, latest - 300)})
    return {
        "provider": "strava",
        "persisted": persisted,
        "provenance": {**listing["provenance"], "persisted": True},
        "checkpoint_advanced": latest is not None and not listing["provenance"]["truncated"],
    }
