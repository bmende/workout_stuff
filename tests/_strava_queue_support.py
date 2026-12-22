from contextlib import nullcontext

import httpx
import pytest

from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient
from coaching.strava_commands import sync_strava

AFTER = 1_735_689_600
BEFORE = AFTER + 86400


def summary(number):
    return {"id": number, "start_date": "2025-01-01T01:00:00Z", "sport_type": "Run"}


class Transport:
    def __init__(self, actions):
        self.actions = iter(actions)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url.rsplit("/", 1)[-1], kwargs.get("params")))
        action = next(self.actions)
        if isinstance(action, httpx.Response):
            return action
        return httpx.Response(200, json=action)


@pytest.fixture
def local(tmp_path):
    store = Store(tmp_path / "test.sqlite3")
    store.migrate()
    tokens = TokenStore(tmp_path / "tokens.json")
    tokens.save("strava", {"access_token": "synthetic", "expires_at": 9_999_999_999})

    def client(*actions):
        return StravaClient("synthetic", "synthetic", tokens, Transport(actions))

    return store, tokens, client


def run(client, store, **kwargs):
    return sync_strava(client, store, lock=nullcontext, **{
        "after": AFTER, "before": BEFORE, "per_page": 2, **kwargs,
    })


def rows(store, sql):
    with store.connection() as db:
        return [tuple(row) for row in db.execute(sql)]


def _anchored(number=71):
    return {**summary(number), "elapsed_time": 10, "name": "synthetic-private-title"}


def _samples():
    return {"time": {"data": [3, 10]}, "heartrate": {"data": [100, 105]}}
