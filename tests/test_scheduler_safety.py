from datetime import UTC, datetime, timedelta

from coaching.locks import exclusive_lock
from coaching.storage import Store
from coaching.sync import Scheduler


def test_scheduler_disabled_independent_failure_restart_and_overlap(tmp_path):
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    lock = tmp_path / ".writer.lock"
    now = datetime(2026, 12, 7, tzinfo=UTC)
    scheduler = Scheduler(store, lock, clock=lambda: now)
    calls = []

    def coros():
        calls.append("coros")
        raise RuntimeError("synthetic")

    def strava():
        store.set_state("job-writes-on-separate-connection", {"safe": True})
        calls.append("strava")
        return {"cursor": "synthetic"}

    jobs = {"coros": coros, "strava": strava}
    assert scheduler.run_due(jobs) == {}
    assert calls == []
    scheduler.set_enabled("coros", True)
    scheduler.set_enabled("strava", True)
    with exclusive_lock(lock):
        assert scheduler.run_due(jobs) == {"sync": "locked"}
    assert calls == []
    assert scheduler.run_due(jobs) == {"coros": "failed", "strava": "ok"}
    restart = Scheduler(store, lock, clock=lambda: now + timedelta(minutes=1))
    assert restart.run_due(jobs) == {"coros": "not_due", "strava": "not_due"}
    assert calls == ["coros", "strava"]
