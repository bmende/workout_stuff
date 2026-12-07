import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest

import coaching.strava as strava
from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient, StravaRateLimitError


class FakeHttp:
    def __init__(self):
        self.calls = []
        self.refreshed = False

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        if url.endswith("/oauth/token"):
            self.refreshed = True
            return httpx.Response(
                200,
                json={
                    "access_token": "fresh-access",
                    "refresh_token": "rotated-refresh",
                    "expires_at": time.time() + 3600,
                },
            )
        page = kwargs["params"].get("page")
        if page == 1:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 1,
                        "sport_type": "Run",
                        "start_date": "2025-01-01T10:00:00Z",
                        "distance": 5000,
                    }
                ],
            )
        return httpx.Response(200, json=[])


def test_strava_oauth_refresh_queries_pagination_and_sync(tmp_path):
    tokens = TokenStore(tmp_path / "tokens.json")
    tokens.save(
        "strava",
        {"access_token": "expired", "refresh_token": "old", "expires_at": 0},
    )
    http = FakeHttp()
    client = StravaClient("id", "secret", tokens, http)
    activities = client.list_activities(per_page=1)
    assert [item["id"] for item in activities] == [1]
    assert http.refreshed
    assert tokens.get("strava")["refresh_token"] == "rotated-refresh"

    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    assert client.incremental_sync(store) == 1
    assert client.incremental_sync(store) == 1
    with store.connection() as db:
        assert db.execute("SELECT COUNT(*) FROM source_records").fetchone()[0] == 1
    assert store.get_state("strava_sync")["after"] == 1735725300


class ScriptedHttp:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return next(self.responses)


def retry_client(tmp_path, responses):
    tokens = TokenStore(tmp_path / "tokens.json")
    tokens.save(
        "strava",
        {"access_token": "test-access", "refresh_token": "unused", "expires_at": 2_000_000_000},
    )
    http = ScriptedHttp(responses)
    return StravaClient("id", "secret", tokens, http), http


def test_retry_after_numeric_delay_is_honored(tmp_path, monkeypatch):
    client, http = retry_client(
        tmp_path,
        [httpx.Response(429, headers={"Retry-After": "3.5"}), httpx.Response(200, json={"id": 1})],
    )
    sleeps = []
    monkeypatch.setattr(strava.time, "sleep", sleeps.append)
    monkeypatch.setattr(strava.time, "time", lambda: 1_000)

    assert client.activity("1") == {"id": 1}
    assert sleeps == [3.5]
    assert len(http.calls) == 2


def test_retry_after_http_date_is_honored_for_503(tmp_path, monkeypatch):
    now = datetime(2025, 1, 1, tzinfo=UTC)
    retry_at = format_datetime(now + timedelta(seconds=12), usegmt=True)
    client, http = retry_client(
        tmp_path,
        [
            httpx.Response(503, headers={"Retry-After": retry_at}),
            httpx.Response(200, json={"id": 1}),
        ],
    )
    sleeps = []
    monkeypatch.setattr(strava.time, "sleep", sleeps.append)
    monkeypatch.setattr(strava.time, "time", lambda: now.timestamp())

    assert client.activity("1") == {"id": 1}
    assert sleeps == [12]
    assert len(http.calls) == 2


@pytest.mark.parametrize("retry_after", ["garbage", "-1", "NaN", "Infinity"])
def test_invalid_retry_after_uses_existing_bounded_backoff(tmp_path, monkeypatch, retry_after):
    client, _ = retry_client(
        tmp_path,
        [httpx.Response(429, headers={"Retry-After": retry_after}), httpx.Response(200, json={})],
    )
    sleeps = []
    monkeypatch.setattr(strava.time, "sleep", sleeps.append)

    assert client.activity("1") == {}
    assert sleeps == [1]


def test_excessive_retry_after_fails_without_sleeping(tmp_path, monkeypatch):
    client, http = retry_client(tmp_path, [httpx.Response(503, headers={"Retry-After": "31"})])
    sleeps = []
    monkeypatch.setattr(strava.time, "sleep", sleeps.append)
    monkeypatch.setattr(strava.time, "time", lambda: 1_000)

    with pytest.raises(StravaRateLimitError) as raised:
        client.activity("1")

    assert raised.value.retry_after_seconds == 31
    assert sleeps == []
    assert len(http.calls) == 1


def test_exhausted_429_raises_rate_limit_error_with_safe_retry_after(tmp_path, monkeypatch):
    client, _ = retry_client(
        tmp_path,
        [
            httpx.Response(429, headers={"Retry-After": "2"}),
            httpx.Response(429, headers={"Retry-After": "2"}),
            httpx.Response(429, headers={"Retry-After": "2"}),
        ],
    )
    sleeps = []
    monkeypatch.setattr(strava.time, "sleep", sleeps.append)
    monkeypatch.setattr(strava.time, "time", lambda: 1_000)

    with pytest.raises(StravaRateLimitError) as raised:
        client.activity("1")

    assert raised.value.retry_after_seconds == 2
    assert sleeps == [2, 2]
