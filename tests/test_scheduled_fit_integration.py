"""Real command/import path with local synthetic MCP responses only."""

import base64
import hashlib
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from test_coros_commands import TOOLS
from test_storage_safety import minimal_fit

from coaching.provider_jobs import provider_jobs
from coaching.storage import Store
from coaching.sync import Scheduler


def test_scheduled_direct_fit_real_commands_and_restart(tmp_path, monkeypatch):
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
    scheduler.set_enabled("coros", True)
    scheduler.run_due(jobs)
    assert len(calls) == 3
    assert store.get_state("coros:fit_quota")["attempts"] == 2
    digest = hashlib.sha256(data).hexdigest()
    assert (tmp_path / "raw" / (digest + ".fit")).read_bytes() == data
    for label, sport in [("run", 100), ("ride", 200)]:
        state = store.get_state(f"coros:fit:{label}:{sport}")
        assert state["status"] == "downloaded" and state["sha256"] == digest
        assert state["response_provenance"]["sha256"]
    now += timedelta(hours=2)
    restarted = Store(tmp_path / "coaching.sqlite3")
    Scheduler(restarted, tmp_path / ".writer.lock", clock=lambda: now).run_due(
        provider_jobs(settings, restarted, clock=lambda: now)
    )
    assert len(calls) == 4 and calls[-1].tool_name == "querySportRecords"
    assert restarted.get_state("coros:fit_quota")["attempts"] == 2
