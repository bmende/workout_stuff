"""Read-only Strava client with injectable HTTP transport."""

from __future__ import annotations

import math
import time
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

import httpx

from .oauth import TokenStore

BASE_URL = "https://www.strava.com/api/v3"
READ_SCOPES = ("read", "activity:read_all")


class StravaError(RuntimeError):
    pass


class StravaRateLimitError(StravaError):
    def __init__(self, message: str, *, retry_after_seconds: float | None = None):
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


MAX_RETRY_AFTER_SECONDS = 30


def _retry_after_seconds(value: str | None, *, now: float) -> float | None:
    """Return a finite, non-negative Retry-After delay, if valid."""
    if not value:
        return None
    try:
        delay = float(value)
    except ValueError:
        try:
            delay = parsedate_to_datetime(value).timestamp() - now
        except (TypeError, ValueError, OverflowError):
            return None
    if not math.isfinite(delay) or delay < 0:
        return None
    return delay


class Http(Protocol):
    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response: ...


class StravaClient:
    def __init__(
        self, client_id: str, client_secret: str, tokens: TokenStore, http: Http | None = None
    ):
        self.client_id, self.client_secret, self.tokens, self.http = (
            client_id,
            client_secret,
            tokens,
            http or httpx.Client(timeout=20),
        )

    def _token(self) -> str:
        token = self.tokens.get("strava")
        if not token:
            raise StravaError("Strava requires initial authorization")
        if float(token.get("expires_at", 0)) <= time.time() + 60:
            response = self.http.request(
                "POST",
                "https://www.strava.com/oauth/token",
                data={
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                    "grant_type": "refresh_token",
                    "refresh_token": token["refresh_token"],
                },
            )
            if response.status_code >= 400:
                raise StravaError("Strava token refresh failed; re-authorize")
            token = response.json()
            self.tokens.save("strava", token)
        return token["access_token"]

    def _get(self, path: str, params: dict | None = None) -> Any:
        for attempt in range(3):
            response = self.http.request(
                "GET",
                BASE_URL + path,
                params=params,
                headers={"Authorization": f"Bearer {self._token()}"},
            )
            if response.status_code not in (429, 500, 502, 503, 504):
                if response.status_code >= 400:
                    raise StravaError(f"Strava API returned {response.status_code}")
                self._raise_if_quota_exhausted(response)
                return response.json()
            retry_after = _retry_after_seconds(
                response.headers.get("Retry-After"), now=time.time()
            )
            if retry_after is not None and retry_after > MAX_RETRY_AFTER_SECONDS:
                raise StravaRateLimitError(
                    "Strava requested a retry delay that exceeds the client limit",
                    retry_after_seconds=retry_after,
                )
            if attempt == 2:
                if response.status_code == 429:
                    raise StravaRateLimitError(
                        "Strava API rate-limit retry exhausted",
                        retry_after_seconds=retry_after,
                    )
                raise StravaError(f"Strava API retry exhausted ({response.status_code})")
            time.sleep(retry_after if retry_after is not None else min(2**attempt, 2))
        raise AssertionError

    @staticmethod
    def _raise_if_quota_exhausted(response: httpx.Response) -> None:
        """Fail before another request when Strava reports an exhausted quota."""
        usage = response.headers.get("X-RateLimit-Usage")
        limit = response.headers.get("X-RateLimit-Limit")
        if not usage or not limit:
            return
        try:
            used_short, used_daily = (int(value.strip()) for value in usage.split(",", 1))
            limit_short, limit_daily = (int(value.strip()) for value in limit.split(",", 1))
        except ValueError:
            return
        if used_short >= limit_short or used_daily >= limit_daily:
            raise StravaRateLimitError("Strava rate quota is exhausted")

    def list_activities(
        self,
        *,
        after: int | None = None,
        before: int | None = None,
        per_page: int = 100,
        max_pages: int = 5,
    ) -> list[dict]:
        """Return a deliberately finite activity listing.

        Callers needing a wider history must make explicit, bounded date-window
        requests. This prevents an accidental full-history crawl from consuming
        the provider's shared rate quota.
        """
        if not 1 <= max_pages <= 5:
            raise ValueError("max_pages must be between 1 and 5")
        params = {"per_page": min(max(per_page, 1), 200), "page": 1}
        if after is not None:
            params["after"] = after
        if before is not None:
            params["before"] = before
        output = []
        for _ in range(max_pages):
            page = self._get("/athlete/activities", params)
            if not isinstance(page, list):
                raise StravaError("Strava activities response is not a list")
            output.extend(page)
            if len(page) < params["per_page"]:
                break
            params["page"] += 1
        return output

    def activity(self, activity_id: str) -> dict:
        return self._get(f"/activities/{activity_id}")

    def streams(self, activity_id: str, keys: list[str]) -> list[dict]:
        return self._get(
            f"/activities/{activity_id}/streams", {"keys": ",".join(keys), "key_by_type": "true"}
        )

    def incremental_sync(self, store, *, after: int | None = None) -> int:
        """Persist summaries idempotently. Checkpoint is an epoch-second overlap cursor."""
        checkpoint = store.get_state("strava_sync") or {}
        cursor = after if after is not None else checkpoint.get("after")
        activities = self.list_activities(after=cursor)
        latest: int | None = None
        for activity in activities:
            store.upsert_source(
                "strava",
                str(activity["id"]),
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
        if latest is not None:
            # Deliberate overlap permits safe reconciliation; upserts prevent duplicates.
            store.set_state("strava_sync", {"after": max(0, latest - 300)})
        return len(activities)
