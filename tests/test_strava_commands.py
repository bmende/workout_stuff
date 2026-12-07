from contextlib import contextmanager

import httpx
import pytest

from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient, StravaError, StravaRateLimitError
from coaching.strava_commands import (
    StravaCommandError,
    get_strava_activity,
    get_strava_streams,
    list_strava_activities,
    sync_strava,
)


class FakeClient:
    def __init__(self, activities=None):
        self.calls = []
        self.activities = activities or [
            {
                "id": 42,
                "sport_type": "Run",
                "start_date": "2025-01-01T10:00:00Z",
                "distance": 5000.0,
            }
        ]

    def list_activities(self, **kwargs):
        self.calls.append(("list", kwargs))
        return self.activities

    def activity(self, activity_id):
        self.calls.append(("activity", activity_id))
        return {"id": int(activity_id), "distance": 5000.0}

    def streams(self, activity_id, keys):
        self.calls.append(("streams", activity_id, keys))
        return [{"type": "time", "data": [0, 1]}, {"type": "watts", "data": [100, 120]}]


@contextmanager
def recording_lock(calls):
    calls.append("entered")
    try:
        yield
    finally:
        calls.append("exited")


def lock_for(calls):
    return lambda: recording_lock(calls)


def test_list_is_finite_json_ready_locked_and_does_not_persist():
    client, calls = FakeClient(), []
    result = list_strava_activities(
        client,
        after=1_735_689_600,
        before=1_735_862_400,
        per_page=2,
        max_pages=2,
        lock=lock_for(calls),
    )
    assert calls == ["entered", "exited"]
    assert result["activities"] == client.activities
    assert result["provenance"]["persisted"] is False
    assert result["provenance"]["truncated"] is False
    assert client.calls == [
        (
            "list",
            {"after": 1_735_689_600, "before": 1_735_862_400, "per_page": 2, "max_pages": 2},
        )
    ]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"after": 1, "before": 1}, "after must be earlier"),
        ({"after": -1}, "non-negative"),
        ({"before": -1}, "non-negative"),
        ({"total_limit": 0}, "limit"),
        ({"total_limit": 51}, "limit"),
        ({"after": 1, "before": 2, "per_page": 51}, "per_page"),
        ({"after": 1, "before": 2, "max_pages": 6}, "max_pages"),
    ],
)
def test_list_rejects_unbounded_or_invalid_requests(kwargs, message):
    with pytest.raises(StravaCommandError, match=message):
        list_strava_activities(FakeClient(), lock=lambda: recording_lock([]), **kwargs)


@pytest.mark.parametrize(
    ("available", "max_pages", "expected_pages", "expected_limit", "truncated"),
    [(12, 5, 2, 5, True), (7, 5, 2, 5, True), (5, 5, 2, 5, False), (12, 1, 1, 4, True)],
)
def test_total_limit_across_fixed_size_pages(
    tmp_path, monkeypatch, available, max_pages, expected_pages, expected_limit, truncated
):
    calls = []

    def get(self, endpoint, params):
        calls.append(params.copy())
        start = (params["page"] - 1) * params["per_page"]
        return [{"id": n} for n in range(start, min(available, start + params["per_page"]))]

    monkeypatch.setattr(StravaClient, "_get", get)
    client = StravaClient("synthetic-id", "synthetic-secret", TokenStore(tmp_path / "tokens.json"))
    result = list_strava_activities(
        client, per_page=4, max_pages=max_pages, total_limit=5, lock=lock_for([])
    )
    assert calls == [{"per_page": 4, "page": n} for n in range(1, expected_pages + 1)]
    assert result["activities"] == [{"id": n} for n in range(expected_limit)]
    assert result["provenance"]["page_limit"] == expected_pages
    assert result["provenance"]["item_limit"] == expected_limit
    assert result["provenance"]["truncated"] is truncated


def test_every_query_requires_lock_and_describes_absent_fields_and_units():
    client, calls = FakeClient(), []
    with pytest.raises(StravaCommandError, match="shared writer lock"):
        get_strava_activity(client, "42")
    detail = get_strava_activity(client, "42", lock=lock_for(calls))
    streams = get_strava_streams(client, 42, ("time", "watts", "heartrate"), lock=lock_for(calls))
    assert calls == ["entered", "exited", "entered", "exited"]
    assert detail["provenance"]["persisted"] is False
    assert detail["provenance"]["absent_fields"] == ["description", "gear", "map"]
    assert streams["provenance"]["absent_fields"] == ["heartrate"]
    assert streams["provenance"]["units"] == {"time": "s", "watts": "W", "heartrate": "bpm"}


def test_keyed_streams_preserve_metadata_and_report_boundary_fields():
    class KeyedStreamsClient(FakeClient):
        def streams(self, activity_id, keys):
            self.calls.append(("streams", activity_id, keys))
            return {
                "time": {
                    "type": "time",
                    "series_type": "time",
                    "original_size": 3,
                    "resolution": "high",
                    "data": [0, 1, 2],
                },
                "watts": {
                    "type": "watts",
                    "series_type": "distance",
                    "original_size": 2,
                    "resolution": "medium",
                    "data": [100, 120],
                },
            }

    client, calls = KeyedStreamsClient(), []
    result = get_strava_streams(
        client,
        42,
        ("time", "watts", "heartrate"),
        lock=lock_for(calls),
    )

    assert result["streams"] == [
        {
            "type": "time",
            "series_type": "time",
            "original_size": 3,
            "resolution": "high",
            "data": [0, 1, 2],
        },
        {
            "type": "watts",
            "series_type": "distance",
            "original_size": 2,
            "resolution": "medium",
            "data": [100, 120],
        },
    ]
    assert [stream["type"] for stream in result["streams"]] == ["time", "watts"]
    assert result["provenance"]["absent_fields"] == ["heartrate"]
    assert result["provenance"]["units"] == {
        "time": "s",
        "watts": "W",
        "heartrate": "bpm",
    }
    assert result["provenance"]["provider"] == "strava"
    assert result["provenance"]["persisted"] is False
    assert client.calls == [("streams", "42", ["time", "watts", "heartrate"])]


@pytest.mark.parametrize(
    "payload",
    [
        {"time": {"type": "distance", "data": [0]}},
        {"time": [0, 1]},
    ],
)
def test_keyed_streams_reject_malformed_metadata(payload):
    class MalformedStreamsClient(FakeClient):
        def streams(self, activity_id, keys):
            return payload

    with pytest.raises(StravaError, match="keyed stream metadata is invalid"):
        get_strava_streams(
            MalformedStreamsClient(),
            42,
            ("time",),
            lock=lambda: recording_lock([]),
        )


def test_truncated_sync_persists_but_does_not_advance_checkpoint(tmp_path):
    activities = [
        {"id": 42, "sport_type": "Run", "start_date": "2025-01-01T10:00:00Z", "distance": 5000.0},
        {"id": 41, "sport_type": "Run", "start_date": "2024-12-31T10:00:00Z", "distance": 3000.0},
    ]
    client, calls = FakeClient(activities), []
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    store.set_state("strava_sync", {"after": 123})
    result = sync_strava(
        client,
        store,
        after=1_735_689_600,
        before=1_735_862_400,
        per_page=2,
        max_pages=1,
        lock=lock_for(calls),
    )
    assert calls == ["entered", "exited"]
    assert result["persisted"] == 2
    assert result["provenance"]["truncated"] is True
    assert result["checkpoint_advanced"] is False
    assert store.get_state("strava_sync") == {"after": 123}
    with store.connection() as db:
        assert db.execute("SELECT COUNT(*) FROM source_records").fetchone()[0] == 2


def test_complete_sync_advances_checkpoint(tmp_path):
    client, calls = FakeClient(), []
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    result = sync_strava(
        client,
        store,
        after=1_735_689_600,
        before=1_735_862_400,
        lock=lock_for(calls),
    )
    assert result["checkpoint_advanced"] is True
    assert store.get_state("strava_sync") == {"after": 1_735_725_300}


def test_rate_header_exhaustion_stops_bounded_follow_up_requests(tmp_path):
    class QuotaHttp:
        def __init__(self):
            self.calls = 0

        def request(self, method, url, **kwargs):
            self.calls += 1
            return httpx.Response(
                200,
                json=[{"id": 1}],
                headers={"X-RateLimit-Usage": "100,1", "X-RateLimit-Limit": "100,1000"},
            )

    tokens = TokenStore(tmp_path / "tokens.json")
    tokens.save("strava", {"access_token": "access", "expires_at": 9_999_999_999})
    http = QuotaHttp()
    with pytest.raises(StravaRateLimitError, match="quota is exhausted"):
        StravaClient("id", "secret", tokens, http).list_activities(per_page=1, max_pages=2)
    assert http.calls == 1
