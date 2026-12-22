import json
import sqlite3
from contextlib import nullcontext

import pytest
from _strava_queue_support import _anchored, _samples, rows, run, summary
from _strava_queue_support import local as local

from coaching.storage import Store
from coaching.strava_commands import sync_strava
from coaching.strava_snapshots import current_strava_snapshot


def test_cli_refresh_validates_before_request_and_reports_budget(local, monkeypatch, capsys):
    from coaching.cli import main

    store, _, client = local
    metadata = _anchored(987654321)
    run(client([metadata], metadata, _samples()), store)
    other = store.upsert_source("coros", "synthetic-provider-id", {})
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic")
    injected = client(metadata)
    monkeypatch.setattr("coaching.strava.StravaClient", lambda *a: injected)
    monkeypatch.setattr("coaching.cli.Store", lambda path: store)
    cmd = ["--data-dir", str(store.path.parent / "cli"), "strava", "refresh",
           "--source-id", "1", "--component", "detail"]
    baseline = rows(store, "SELECT * FROM strava_component_jobs")
    assert main([*cmd, "--source-id", str(other)]) == 1
    assert main([*cmd, "--max-requests", "0"]) == 1
    assert rows(store, "SELECT * FROM strava_component_jobs") == baseline
    assert not injected.http.calls
    assert "synthetic-provider-id" not in capsys.readouterr().err

    with store.connection() as db:
        db.execute("""CREATE TRIGGER reject_test_refresh BEFORE UPDATE ON strava_component_jobs
                      WHEN NEW.component='streams' BEGIN
                      SELECT RAISE(ABORT, 'synthetic-sensitive-storage-diagnostic'); END""")
    both = [*cmd, "--component", "streams", "--max-requests", "1"]
    assert main(both) == 1
    assert not injected.http.calls
    assert rows(store, "SELECT * FROM strava_component_jobs") == baseline
    assert "synthetic-sensitive-storage-diagnostic" not in capsys.readouterr().err
    with store.connection() as db:
        db.execute("DROP TRIGGER reject_test_refresh")
    assert main(both) == 0
    output = capsys.readouterr().out
    assert "987654321" not in output and "synthetic-private-title" not in output
    report = json.loads(output)
    assert report["budget"]["attempts"] == 1
    assert [job["state"] for job in report["components"]] == ["completed", "pending"]
    assert all(job["last_good_fetch_id"] for job in report["components"])
    assert len(injected.http.calls) == 1


def test_schema_7_keeps_schema_6_jobs_without_inventing_fetches(tmp_path, monkeypatch):
    from coaching import storage

    store = Store(tmp_path / "upgrade.sqlite3")
    with monkeypatch.context() as patch:
        patch.setattr(storage, "SCHEMA_VERSION", 6)
        store.migrate()
    source_id = store.upsert_source("strava", "71", _anchored())
    detail = store.record_acquisition(
        source_id, "detail", _anchored(), matching_inputs={}, parser_version="strava-queue-v1",
        normalizer_version="raw-only-v1", promote=False,
    )
    with store.connection() as db:
        db.execute("""INSERT INTO strava_component_jobs
                      VALUES (?, 'detail', 'completed', 3, 123, NULL, ?)""",
                   (source_id, detail.acquisition_id))
    store.migrate()
    store.migrate()
    jobs = rows(store, "SELECT state, attempts, acquisition_id, maintenance_action "
                       "FROM strava_component_jobs")
    assert jobs == [("completed", 3, detail.acquisition_id, None)]
    assert rows(store, "SELECT count(*) FROM strava_fetches") == [(0,)]
    assert current_strava_snapshot(store, source_id) is None


_FETCH_COPY = """source_id, component, acquisition_id, fetched_at, external_id,
                anchor_json, anchor_generation, evidence_sha256, summary_fetch_id,
                detail_fetch_id, time_end_seconds"""
_SNAPSHOT_COPY = "source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id, input_fingerprint"


@pytest.mark.parametrize("recursive", [0, 1])
def test_fetch_and_snapshot_replacement_guards(local, recursive):
    from coaching.strava_snapshots import _snapshot

    store, _, client = local
    meta = _anchored()
    run(client([meta], meta, _samples()), store)
    with store.connection() as db:
        db.execute(f"PRAGMA recursive_triggers={recursive}")
        for table, columns, field, changed in (
            ("strava_fetches", _FETCH_COPY, "fetched_at", "'changed'"),
            ("strava_coherent_snapshots", _SNAPSHOT_COPY, "input_fingerprint", "'changed'"),
        ):
            before = db.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()
            for alias in ("id", "rowid", "_rowid_", "oid"):
                with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                    db.execute(f"INSERT OR REPLACE INTO {table}({alias}, {columns}) "
                               f"SELECT id, {columns.replace(field, changed)} FROM {table}")
            if table == "strava_coherent_snapshots":
                with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                    db.execute(f"INSERT OR REPLACE INTO {table}({columns}) "
                               f"SELECT {columns.replace(field, changed)} FROM {table}")
                # A new tuple with valid roles exercises the -1 guard, not the tuple guard.
                detail = db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}) "
                                    f"SELECT {_FETCH_COPY} FROM strava_fetches "
                                    "WHERE component='detail' RETURNING id").fetchone()[0]
                values = columns.replace("detail_fetch_id", str(detail))
            else:
                values = columns
            with pytest.raises(sqlite3.IntegrityError, match="-1 is reserved"):
                db.execute(f"INSERT OR REPLACE INTO {table}(rowid, {columns}) "
                           f"SELECT -1, {values} FROM {table} LIMIT 1")
            assert db.execute(f"SELECT * FROM {table} ORDER BY id").fetchall() == before
        _snapshot(db, 1)
        assert db.execute("SELECT count(*) FROM strava_coherent_snapshots").fetchone()[0] == 1


def test_fetch_allocator_avoids_implicit_minus_one(local):
    store, _, client = local
    meta = _anchored()
    run(client([meta]), store, max_requests=1)
    # Exercise the allocator against a synthetic database with a negative high-water mark.
    with store.connection() as db:
        db.execute("DROP TRIGGER strava_fetches_no_update")
        db.execute("PRAGMA defer_foreign_keys=ON")
        db.execute("UPDATE strava_fetches SET id=-2")
        db.execute("UPDATE strava_last_good_fetches SET fetch_id=-2")
    sync_strava(client(meta, _samples()), store, lock=nullcontext, drain_only=True)
    assert rows(store, "SELECT id FROM strava_fetches ORDER BY id") == [(-2,), (1,), (2,)]
    assert current_strava_snapshot(store, 1)


def test_fetch_and_snapshot_references_enforce_roles(local):
    from coaching.strava_snapshots import _snapshot

    store, _, client = local
    meta = _anchored()
    run(client([meta], meta, _samples()), store)
    current = current_strava_snapshot(store, 1)
    with store.connection() as db:
        for column, foreign_role in (("summary", "detail"), ("detail", "summary")):
            values = _FETCH_COPY.replace(
                f"{column}_fetch_id", str(current[f"{foreign_role}_fetch_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}) SELECT {values} "
                           "FROM strava_fetches WHERE component='streams'")
        for column, foreign_role in (("summary", "detail"), ("detail", "streams"),
                                     ("streams", "summary")):
            values = _SNAPSHOT_COPY.replace(
                f"{column}_fetch_id", str(current[f"{foreign_role}_fetch_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                db.execute(f"INSERT INTO strava_coherent_snapshots({_SNAPSHOT_COPY}) "
                           f"SELECT {values} FROM strava_coherent_snapshots")
        with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
            db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}, summary_role) "
                       f"SELECT {_FETCH_COPY}, 'detail' FROM strava_fetches "
                       "WHERE component='streams'")
    # Simulate a malformed externally written stream observation with FKs disabled.
    with store.connection() as db:
        db.execute("PRAGMA foreign_keys=OFF")
        values = _FETCH_COPY.replace("summary_fetch_id,\n                detail_fetch_id",
                                     "detail_fetch_id, summary_fetch_id")
        swapped = db.execute(
            f"INSERT INTO strava_fetches({_FETCH_COPY}) SELECT {values} "
            "FROM strava_fetches WHERE component='streams' RETURNING id",
        ).fetchone()
        db.execute(
            "UPDATE strava_last_good_fetches SET fetch_id=? WHERE component='streams'", swapped,
        )
    with store.connection() as db:
        _snapshot(db, 1)
    assert current_strava_snapshot(store, 1) is None
    assert rows(store, "SELECT count(*) FROM strava_coherent_snapshots") == [(1,)]


@pytest.mark.parametrize("secret_kind", ["directory", "insecure_file"])
def test_cli_reset_does_not_load_credentials(local, tmp_path, monkeypatch, capsys, secret_kind):
    from coaching.cli import main

    store, _, client = local
    run(client([summary(1)], {"id": 1}, {}), store)
    monkeypatch.setattr("coaching.cli.Store", lambda path: store)
    secrets = tmp_path / "synthetic-sensitive-secrets"
    if secret_kind == "directory":
        secrets.mkdir()
    else:
        secrets.write_text("[strava]\nclient_secret = 'synthetic'\n")
        secrets.chmod(0o644)
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    assert main(["strava", "reset", "--source-id", "1", "--component", "streams"]) == 0
    output = capsys.readouterr()
    assert not output.err
    assert json.loads(output.out)["components"][0]["state"] == "pending"


@pytest.mark.parametrize("command", [
    ["strava", "reset", "--source-id", "1", "--component", "streams"],
    ["strava", "refresh", "--source-id", "1", "--component", "streams"],
    ["strava", "reconcile", "--start", "2025-01-01", "--end", "2025-01-01"],
])
@pytest.mark.parametrize("stage", ["config", "initialize", "migrate"])
def test_cli_maintenance_bootstrap_errors_are_sanitized(tmp_path, monkeypatch, capsys,
                                                        command, stage):
    from coaching.cli import main

    private_path = tmp_path / "synthetic-sensitive-bootstrap"
    if stage == "config":
        private_path.mkdir()
        monkeypatch.setenv("COACHING_CONFIG_PATH", str(private_path))
    elif stage == "initialize":
        private_path.touch()
        monkeypatch.setenv("COACHING_DATA_DIR", str(private_path))
    else:
        def fail_migration(self):
            raise sqlite3.OperationalError(str(private_path))

        monkeypatch.setattr(Store, "migrate", fail_migration)
    assert main(command) == 1
    output = capsys.readouterr()
    assert not output.out
    assert output.err == "Strava maintenance failed: local configuration or storage unavailable\n"
