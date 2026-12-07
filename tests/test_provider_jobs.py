"""Controlled-clock FIT queue tests; no live providers or credentials."""

from types import SimpleNamespace

import pytest

from coaching.coros_commands import CorosCommandError
from coaching.provider_jobs import acquire_coros_fits, provider_jobs
from coaching.storage import Store
from coaching.sync import Scheduler


def setup(tmp_path, monkeypatch, failures=()):
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    calls = []
    commands = SimpleNamespace(store=store, writer_locked=True)
    commands.select = lambda label, sport: setattr(commands, "pair", (label, sport))

    def fetch(service, *, direct):
        assert service.writer_locked and direct
        label, sport = service.pair
        calls.append(label)
        if label in failures:
            raise CorosCommandError("unavailable")
        store.set_state(f"coros:fit:{label}:{sport}", {"status": "downloaded"})
        return {"status": "downloaded"}

    monkeypatch.setattr("coaching.provider_jobs.fetch_selected_fit", fetch)
    return commands, calls


def pairs(*labels):
    return [{"labelId": label, "sportType": 100} for label in labels]


def test_queue_bound_restart_and_independent_retry(tmp_path, monkeypatch):
    commands, calls = setup(tmp_path, monkeypatch, failures={"a"})
    activities = pairs("c", "a", "b", "b") + [{"labelId": "other", "sportType": 999}]
    first = acquire_coros_fits(commands, activities, now=1000)
    assert calls == ["a", "b"]
    assert first["attempted"] == 2 and first["failed"] == first["downloaded"] == 1
    commands.store = Store(tmp_path / "coaching.sqlite3")
    second = acquire_coros_fits(commands, activities, now=1100)
    assert calls == ["a", "b", "c"]
    assert second["skipped"] == 2
    acquire_coros_fits(commands, activities, now=1300)
    assert calls == ["a", "b", "c", "a"]
    for now in (2000, 4000, 8000, 16000):
        acquire_coros_fits(commands, activities, now=now)
    assert calls.count("a") == 5
    assert commands.store.get_state("coros:scheduled_fit:a:100")["status"] == "exhausted"


def test_quota_deferred_without_consuming_item_attempt(tmp_path, monkeypatch):
    import json
    from datetime import date

    from test_coros_commands import TOOLS, Invoker

    from coaching.coros_commands import CorosCommands
    from coaching.locks import exclusive_lock

    (tmp_path / "raw").mkdir()
    (tmp_path / "raw/coros-mcp-tools.json").write_text(json.dumps({"tools": TOOLS}))
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    invoke = Invoker()

    def run_invoker(operation):
        response = invoke(operation)
        if operation.tool_name == "querySportRecords":
            response["structuredContent"]["activities"][0]["sportType"] = 100
        return response

    commands = CorosCommands(tmp_path, store, run_invoker, writer_locked=True)
    monkeypatch.setattr("coaching.coros_commands.time.time", lambda: 1100)
    with exclusive_lock(tmp_path / ".writer.lock"):
        activities = commands.history(date(2025, 1, 1), date(2025, 1, 2))
        store.set_state("coros:fit_quota", {"started_at": 1000, "attempts": 50})
        # Scheduler thinks the quota expired; command wall clock says it is active.
        for _ in range(6):
            outcome = acquire_coros_fits(commands, activities, now=100000)
            assert outcome["quota_blocked"] and outcome["attempted"] == 0
        assert len(invoke.calls) == 1  # History only, never a FIT call.
        assert store.get_state("coros:scheduled_fit:known:100") == {}


def test_interrupted_reservation_defers_retry(tmp_path, monkeypatch):
    commands, calls = setup(tmp_path, monkeypatch)

    def crash(*args, **kwargs):
        raise OSError("storage interrupted")

    monkeypatch.setattr("coaching.provider_jobs.fetch_selected_fit", crash)
    with pytest.raises(OSError):
        acquire_coros_fits(commands, pairs("a"), now=1000)
    assert commands.store.get_state("coros:scheduled_fit:a:100")["retry_after"] == 1300
    assert acquire_coros_fits(commands, pairs("a"), now=1100)["attempted"] == 0


def test_enabled_callback_runs_under_lock_and_persists_checkpoint(tmp_path, monkeypatch):
    from datetime import UTC, datetime, timedelta

    from coaching.locks import ProcessLocked, exclusive_lock

    commands, calls = setup(tmp_path, monkeypatch)
    (tmp_path / "tokens").mkdir()
    (tmp_path / "tokens/coros-mcp.json").touch()
    now = datetime(2026, 1, 7, tzinfo=UTC)
    history_calls = []

    def history(start, end, *, limit):
        assert start == (now - timedelta(days=6)).date()
        assert end == now.date() and limit == 20
        with pytest.raises(ProcessLocked):
            with exclusive_lock(tmp_path / ".writer.lock"):
                pass
        history_calls.append(True)
        return pairs("b", "a")

    commands.history = history
    monkeypatch.setattr("coaching.provider_jobs.CorosCommands", lambda *a, **kw: commands)
    settings = SimpleNamespace(data_dir=tmp_path, strava_client_id=None, strava_client_secret=None)
    scheduler = Scheduler(commands.store, tmp_path / ".writer.lock", clock=lambda: now)
    scheduler.set_enabled("coros", True)
    jobs = provider_jobs(settings, commands.store, clock=lambda: now)
    scheduler.run_due(jobs)
    assert calls == ["a", "b"] and history_calls == [True]
    assert scheduler.run_due(jobs) == {"coros": "not_due"}
    # Restart at the next due time: summaries may refresh, stored FITs do not.
    now += timedelta(hours=2)
    restarted = Scheduler(
        Store(tmp_path / "coaching.sqlite3"), tmp_path / ".writer.lock", clock=lambda: now
    )
    restarted.run_due(jobs)
    assert calls == ["a", "b"] and history_calls == [True, True]


def test_disabled_coros_job_never_calls_history(tmp_path, monkeypatch):
    commands, calls = setup(tmp_path, monkeypatch)
    tokens = tmp_path / "tokens"
    tokens.mkdir()
    (tokens / "coros-mcp.json").touch()
    settings = SimpleNamespace(data_dir=tmp_path, strava_client_id=None, strava_client_secret=None)
    monkeypatch.setattr(
        "coaching.provider_jobs.invoke_coros_operation",
        lambda *a, **kw: pytest.fail("provider called"),
    )
    jobs = provider_jobs(settings, commands.store)
    scheduler = Scheduler(commands.store, tmp_path / ".writer.lock")
    assert scheduler.run_due(jobs) == {}
    assert calls == []
