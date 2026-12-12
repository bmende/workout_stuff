"""Real command/import path with local synthetic MCP responses only."""

import base64
import hashlib
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_coros_commands import TOOLS
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommandError, CorosCommands
from coaching.coros_fit import fetch_selected_fit
from coaching.provider_jobs import provider_jobs
from coaching.storage import Store
from coaching.sync import Scheduler


def test_manual_and_queued_fit_share_verified_completion(tmp_path, monkeypatch):
    (tmp_path / "raw").mkdir(mode=0o700)
    (tmp_path / "tmp").mkdir(mode=0o700)
    (tmp_path / "tokens").mkdir(mode=0o700)
    (tmp_path / "tokens/coros-mcp.json").touch()
    (tmp_path / "raw/coros-mcp-tools.json").write_text(json.dumps({"tools": TOOLS}))
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    now = datetime(2026, 1, 7, tzinfo=UTC)
    calls = []
    data = minimal_fit()

    def invoke(data_dir, operation, **kwargs):
        calls.append(operation)
        if operation.tool_name == "querySportRecords":
            return {
                "structuredContent": {
                    "activities": [
                        {"labelId": "run", "sportType": 100},
                        {"labelId": "ride", "sportType": 200},
                    ]
                }
            }
        assert operation.tool_name == "downloadActivityFitFiles"
        if kwargs.get('on_tool_admit') is not None:
            kwargs['on_tool_admit']()
        assert operation.arguments in (
            {"labelId": "run", "sportType": 100, "limit": 1},
            {"labelId": "ride", "sportType": 200, "limit": 1},
        )
        return {
            "content": [
                {
                    "type": "resource",
                    "resource": {
                        "mimeType": "application/octet-stream",
                        "blob": base64.b64encode(data).decode(),
                    },
                }
            ]
        }

    monkeypatch.setattr("coaching.provider_jobs.invoke_coros_operation", invoke)
    monkeypatch.setattr("coaching.coros_commands.time.time", lambda: now.timestamp())
    settings = SimpleNamespace(data_dir=tmp_path, strava_client_id=None, strava_client_secret=None)
    jobs = provider_jobs(settings, store, clock=lambda: now)
    scheduler = Scheduler(store, tmp_path / ".writer.lock", clock=lambda: now)
    assert scheduler.run_due(jobs) == {} and calls == []
    manual = CorosCommands(tmp_path, store, lambda operation: invoke(tmp_path, operation))
    run = {"labelId": "run", "sportType": 100}
    store.upsert_source("coros", "run", run, sport="100")
    store.set_state("coros:fit:run:100", {"status": "downloaded"})
    store.set_state("coros:fit:ride:200", {"status": "downloaded", "sha256": "a" * 64})
    manual.select("run", 100)
    assert fetch_selected_fit(manual)["status"] == "downloaded"
    scheduler.set_enabled("coros", True)
    scheduler.run_due(jobs)
    assert len(calls) == 3
    assert store.get_state("coros:fit_quota")["reservations"] == [
        datetime(2026, 1, 7, tzinfo=UTC).timestamp()
    ] * 2
    digest = hashlib.sha256(data).hexdigest()
    assert (tmp_path / "raw" / (digest + ".fit")).read_bytes() == data
    with store.connection() as db:
        rows = db.execute(
            """SELECT a.* FROM live_fit_acquisitions a JOIN live_fit_source_file_relations r
               ON r.acquisition_id=a.id ORDER BY a.id"""
        ).fetchall()
        assert db.execute("SELECT count(*) FROM original_files").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM source_links").fetchone()[0] == 0
    assert [(r["label_id"], r["sport_type"]) for r in rows] == [("run", "100"), ("ride", "200")]
    for row in rows:
        assert row["sha256"] == digest and row["delivery"] == "blob"
        saved = (tmp_path / row["response_path"]).read_bytes()
        assert hashlib.sha256(saved).hexdigest() == row["response_sha256"]
        assert json.loads(saved)["arguments"]["labelId"] == row["label_id"]
    manual.select("ride", 200)
    assert fetch_selected_fit(manual)["status"] == "already_downloaded"
    now += timedelta(hours=2)
    restarted = Store(tmp_path / "coaching.sqlite3")
    Scheduler(restarted, tmp_path / ".writer.lock", clock=lambda: now).run_due(
        provider_jobs(settings, restarted, clock=lambda: now)
    )
    assert len(calls) == 4 and calls[-1].tool_name == "querySportRecords"
    assert restarted.get_state("coros:fit_quota")["reservations"] == [
        datetime(2026, 1, 7, tzinfo=UTC).timestamp()
    ] * 2
    with restarted.connection() as db:
        assert [tuple(r) for r in db.execute(
            'SELECT state,attempts FROM coros_fit_jobs ORDER BY source_id'
        )] == [('completed', 0), ('completed', 1)]
    original = tmp_path / 'raw' / (digest + '.fit')
    original.write_bytes(b'x' * len(data))
    with pytest.raises(CorosCommandError):
        fetch_selected_fit(manual)
    assert len(calls) == 5 and original.read_bytes() == b'x' * len(data)
    with restarted.connection() as db:
        assert db.execute('SELECT count(*) FROM live_fit_acquisitions').fetchone()[0] == 2
