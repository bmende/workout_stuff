"""Read-only Strava client with injectable HTTP transport."""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Protocol

import httpx

from .oauth import TokenStore

BASE_URL = "https://www.strava.com/api/v3"
READ_SCOPES = ("read", "activity:read_all")


class StravaError(RuntimeError):
    pass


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
                return response.json()
            if attempt == 2:
                raise StravaError(f"Strava API retry exhausted ({response.status_code})")
            time.sleep(min(2**attempt, 2))
        raise AssertionError

    def list_activities(
        self, *, after: int | None = None, before: int | None = None, per_page: int = 100
    ) -> list[dict]:
        params = {"per_page": min(max(per_page, 1), 200), "page": 1}
        if after is not None:
            params["after"] = after
        if before is not None:
            params["before"] = before
        output = []
        while True:
            page = self._get("/athlete/activities", params)
            output.extend(page)
            if len(page) < params["per_page"]:
                return output
            params["page"] += 1

    def activity(self, activity_id: str) -> dict:
        return self._get(f"/activities/{activity_id}")

    def streams(self, activity_id: str, keys: list[str]) -> list[dict]:
        return self._get(
            f"/activities/{activity_id}/streams", {"keys": ",".join(keys), "key_by_type": "false"}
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
