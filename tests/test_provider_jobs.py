"""Controlled-clock FIT queue tests; no live providers or credentials."""

import json
from types import SimpleNamespace

import pytest
from test_coros_commands import TOOLS
from test_coros_fit_delivery import embedded_fit
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommandError, CorosCommands
from coaching.provider_jobs import acquire_coros_fits, provider_jobs
from coaching.storage import Store
from coaching.sync import Scheduler


def setup(tmp_path, monkeypatch, failures=()):
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    calls = []
    (tmp_path / "raw").mkdir(mode=0o700)
    (tmp_path / "raw/coros-mcp-tools.json").write_text(json.dumps({"tools": TOOLS}))
    for pair in pairs("a", "b", "c"):
        store.upsert_source("coros", pair["labelId"], pair, sport="100")

    def invoke(operation):
        assert operation.tool_name == "downloadActivityFitFiles"
        label = operation.arguments["labelId"]
        calls.append(label)
        if label in failures:
            raise CorosCommandError("unavailable")
        return embedded_fit(minimal_fit())

    return CorosCommands(tmp_path, store, invoke, writer_locked=True), calls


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


def test_malformed_delivery_does_not_abort_later_scheduled_item(tmp_path, monkeypatch):
    commands, calls = setup(tmp_path, monkeypatch)
    invoke = commands.invoke

    def malformed_first(operation):
        response = invoke(operation)
        if operation.arguments["labelId"] == "a":
            response["content"][0]["resource"]["mimeType"] = {"invalid": True}
        return response

    from coaching.locks import exclusive_lock

    commands.invoke = malformed_first
    with exclusive_lock(tmp_path / ".writer.lock"):
        outcome = acquire_coros_fits(commands, pairs("a", "b"), now=1000)
    assert calls == ["a", "b"]
    assert outcome["attempted"] == 2 and outcome["failed"] == outcome["downloaded"] == 1
    assert commands.store.get_state("coros:scheduled_fit:a:100")["status"] == "retry"
    with commands.store.connection() as db:
        assert [row[0] for row in db.execute("SELECT label_id FROM live_fit_acquisitions")] == ["b"]
        assert db.execute("SELECT count(*) FROM live_fit_source_file_relations").fetchone()[0] == 1


@pytest.mark.parametrize("opaque_text", ["9" * 5000, "\ud800"], ids=["long-number", "surrogate"])
def test_sdk_opaque_fit_text_does_not_abort_queue(tmp_path, monkeypatch, capsys, opaque_text):
    from mcp.types import CallToolResult

    from coaching.locks import exclusive_lock

    commands, calls = setup(tmp_path, monkeypatch)
    invoke = commands.invoke

    def sdk_response(operation):
        response = invoke(operation)
        if operation.arguments["labelId"] == "a":
            response["content"].append({"type": "text", "text": opaque_text})
        response["content"][0]["resource"]["uri"] = "https://files.example.test/synthetic.fit"
        return CallToolResult.model_validate(response).model_dump(by_alias=True, mode="json")

    commands.invoke = sdk_response
    with exclusive_lock(tmp_path / ".writer.lock"):
        outcome = acquire_coros_fits(commands, pairs("a", "b"), now=1000)
    assert calls == ["a", "b"]
    assert outcome == dict(attempted=2, downloaded=2, failed=0, skipped=0, quota_blocked=False)
    with commands.store.connection() as db:
        rows = db.execute(
            """SELECT a.label_id, a.response_path FROM live_fit_acquisitions a
               JOIN live_fit_source_file_relations r ON r.acquisition_id=a.id ORDER BY a.label_id"""
        ).fetchall()
    assert [row[0] for row in rows] == ["a", "b"]
    path = tmp_path / rows[0][1]
    assert path.stat().st_mode & 0o077 == 0
    envelope = json.loads(path.read_bytes())
    assert envelope["response"]["content"][1]["text"] == opaque_text
    captured = capsys.readouterr()
    assert captured.out == captured.err == ""


def test_quota_deferred_without_consuming_item_attempt(tmp_path, monkeypatch):
    import json
    from datetime import date

    from test_coros_commands import TOOLS, Invoker

    from coaching.coros_commands import CorosCommands
    from coaching.locks import exclusive_lock

    (tmp_path / "raw").mkdir(mode=0o700)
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
