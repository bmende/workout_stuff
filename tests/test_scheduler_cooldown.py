"""Provider cooldowns persist across invocations; no real provider access."""

from datetime import UTC, datetime, timedelta

import pytest

from coaching.storage import Store
from coaching.strava import StravaRateLimitError
from coaching.sync import Scheduler


@pytest.mark.parametrize("provider_error", [False, True])
def test_completion_near_datetime_limit_persists_failure(tmp_path, provider_error):
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    scheduler = Scheduler(store, tmp_path / ".writer.lock", clock=lambda: now)
    scheduler.set_enabled("strava", True)

    def fail():
        nonlocal now
        now = datetime.max.replace(tzinfo=UTC) - timedelta(seconds=1)
        if provider_error:
            raise StravaRateLimitError("synthetic", retry_after_seconds=0)
        raise RuntimeError("synthetic")

    assert scheduler.run_due({"strava": fail}) == {"strava": "failed"}
    state = scheduler.status()["strava"]
    assert state["last_outcome"] == "failed"
    assert state["retry_after_at"] == datetime.max.replace(tzinfo=UTC).isoformat()


@pytest.mark.parametrize("seconds", [7200, 60, None, -1, float("nan"), float("inf"), 1e300])
def test_provider_cooldown_uses_completion_time_and_survives_restart(tmp_path, seconds):
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    now = datetime(2026, 1, 1, tzinfo=UTC)
    lock = tmp_path / ".writer.lock"
    scheduler = Scheduler(store, lock, clock=lambda: now)
    scheduler.set_enabled("strava", True)
    scheduler.set_enabled("coros", True)
    calls = []

    def strava():
        nonlocal now
        calls.append("strava")
        now += timedelta(minutes=2)
        raise StravaRateLimitError("synthetic cooldown", retry_after_seconds=seconds)

    jobs = {"strava": strava, "coros": lambda: {"ok": True}}
    assert scheduler.run_due(jobs) == {"coros": "ok", "strava": "failed"}
    if seconds == 1e300:
        expected = datetime.max.replace(tzinfo=UTC)
    elif seconds == 7200:
        expected = now + timedelta(seconds=7200)
    else:
        expected = now + timedelta(minutes=5)
    assert scheduler.status()["strava"]["retry_after_at"] == expected.isoformat()
    now += timedelta(minutes=1)
    restarted = Scheduler(Store(tmp_path / "coaching.sqlite3"), lock, clock=lambda: now)
    assert restarted.run_due(jobs)["strava"] == "not_due"
    assert calls == ["strava"]
    if seconds == 7200:
        now = expected
        assert restarted.run_due({"strava": lambda: {"resumed": True}})["strava"] == "ok"
        assert restarted.status()["strava"]["retry_after_at"] is None
