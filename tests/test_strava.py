import time

import httpx

from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient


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
