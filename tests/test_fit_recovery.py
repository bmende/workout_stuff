import hashlib
import sqlite3
from contextlib import closing

import pytest
from test_coros_fit_delivery import PAIR, embedded_fit
from test_coros_fit_delivery import live as _delivery_fixture

from coaching import live_fit
from coaching.coros_fit import fetch_selected_fit
from coaching.live_fit import FitRecoveryOutcome, LiveFitError, recover_fit_intents


@pytest.fixture(name="live_fixture")
def _live_fixture(tmp_path):
    return _delivery_fixture.__wrapped__(tmp_path)


class Interrupted(BaseException):
    pass


def counts(store):
    with store.connection() as db:
        return tuple(
            db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in (
                "live_fit_intents",
                "original_files",
                "live_fit_acquisitions",
                "live_fit_source_file_relations",
                "live_fit_intent_completions",
            )
        )


def interrupt(monkeypatch, commands, stage, **options):
    def fail(point):
        if point == stage:
            committed = stage != "before_intent_commit"
            assert counts(commands.store)[0] >= int(committed)
            raise Interrupted

    with monkeypatch.context() as context:
        context.setattr(live_fit, "_checkpoint", fail)
        with pytest.raises(Interrupted):
            fetch_selected_fit(commands, **options)


@pytest.mark.parametrize('schema_version', [5, 6, 7])
def test_recovery_and_verified_shortcuts_before_schema8(tmp_path, monkeypatch, schema_version):
    with monkeypatch.context() as patch:
        patch.setattr('coaching.storage.SCHEMA_VERSION', schema_version)
        commands, calls, _ = _delivery_fixture.__wrapped__(tmp_path)
    interrupt(monkeypatch, commands, 'during_completion')
    assert recover_fit_intents(commands.store).outcomes == (FitRecoveryOutcome(1, 'recovered'),)
    assert commands.fit()['status'] == 'already_downloaded'
    assert fetch_selected_fit(commands)['status'] == 'already_downloaded'
    assert len(calls) == 1
    with commands.store.connection() as db:
        version = db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]
        assert version == schema_version
        assert db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='coros_fit_jobs'"
        ).fetchone() is None


def fit_path(commands, data):
    return commands.data_dir / "raw" / (hashlib.sha256(data).hexdigest() + ".fit")


@pytest.mark.parametrize(
    ("stage", "before", "status"),
    [
        ("before_intent_commit", (0, 0, 0, 0, 0), None),
        ("after_intent_commit", (1, 0, 0, 0, 0), "unresolved"),
        ("after_promotion", (1, 0, 0, 0, 0), "recovered"),
        ("during_completion", (1, 0, 0, 0, 0), "recovered"),
        ("after_completion_commit", (1, 1, 1, 1, 1), "already_complete"),
    ],
)
def test_acquisition_recovers_orphan_bytes(live_fixture, monkeypatch, stage, before, status):
    commands, calls, data = live_fixture
    interrupt(monkeypatch, commands, stage)
    assert counts(commands.store) == before
    assert fit_path(commands, data).exists() == (status in ("recovered", "already_complete"))
    page = recover_fit_intents(commands.store)
    expected = (
        ()
        if status is None
        else (
            FitRecoveryOutcome(
                1,
                status,
                "missing_file" if status == "unresolved" else None,
            ),
        )
    )
    assert page.outcomes == expected and page.next_cursor is None
    if status in ("recovered", "already_complete"):
        assert counts(commands.store) == (1, 1, 1, 1, 1)
        assert recover_fit_intents(commands.store).outcomes == (
            FitRecoveryOutcome(1, "already_complete"),
        )
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        ("bytes", "digest_mismatch"),
        ("missing", "missing_file"),
        ("unsafe", "unsafe_file"),
        ("size", "size_mismatch"),
        ("version", "parser_version_mismatch"),
        ("response", "response_digest_mismatch"),
        ("source", "source_identity_changed"),
        ("quarantine", "conflicting_source_identity"),
    ],
)
def test_recovery_reports_safe_unresolved(live_fixture, monkeypatch, damage, reason):
    commands, _, data = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    path = fit_path(commands, data)
    if damage == "bytes":
        path.write_bytes(bytes(len(data)))
    elif damage == "size":
        path.write_bytes(b"x")
    elif damage == "missing":
        path.unlink()
    elif damage == "unsafe":
        path.unlink()
        path.symlink_to("unknown.fit")
    elif damage == "version":
        monkeypatch.setattr(live_fit, "version", lambda _: "unavailable-version")
    elif damage == "response":
        (envelope,) = (path.parent / "coros-mcp").glob("*.json")
        envelope.write_bytes(b"{}")
    elif damage == "source":
        commands.store.upsert_source(
            "coros", PAIR["labelId"], {**PAIR, "changed": True}, sport="100"
        )
    else:
        result = commands.store.record_acquisition(
            1, 'detail', {'labelId': 'different', 'sportType': 100},
            coros_identity=(PAIR['labelId'], 100), matching_inputs={},
            parser_version='test', normalizer_version='test',
        )
        assert result.status == 'quarantined'
    assert recover_fit_intents(commands.store).outcomes == (
        FitRecoveryOutcome(1, "unresolved", reason),
    )
    assert counts(commands.store) == (1, 0, 0, 0, 0)
    if damage == "missing":
        path.touch(mode=0o600)
        path.write_bytes(data)
        assert recover_fit_intents(commands.store).outcomes == (FitRecoveryOutcome(1, "recovered"),)


def test_shared_bytes_have_independent_intents_and_stable_cursor(live_fixture, monkeypatch):
    commands, calls, _ = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    second = "synthetic-second"
    commands.store.upsert_source("coros", second, {**PAIR, "labelId": second}, sport="100")
    commands.select(second, 100)
    interrupt(monkeypatch, commands, "after_promotion")
    page = recover_fit_intents(commands.store, limit=1)
    assert page.outcomes == (FitRecoveryOutcome(1, "recovered"),) and page.next_cursor == 1
    page = recover_fit_intents(commands.store, limit=1, cursor=page.next_cursor)
    assert page.outcomes == (FitRecoveryOutcome(2, "recovered"),) and page.next_cursor is None
    assert counts(commands.store) == (2, 1, 2, 2, 2) and len(calls) == 2
    assert all(
        row.status == "already_complete" for row in recover_fit_intents(commands.store).outcomes
    )


def test_recovery_continues_around_conflicting_original_path(live_fixture, monkeypatch):
    commands, _, data = live_fixture
    store = commands.store
    for n in range(1, 4):
        label = f"synthetic-{n}"
        store.upsert_source("coros", label, {**PAIR, "labelId": label}, sport="100")
        commands.select(label, 100)
        envelope = embedded_fit(data * n)
        commands.invoke = lambda _, envelope=envelope: envelope
        interrupt(monkeypatch, commands, "after_promotion")

    path = fit_path(commands, data * 2).relative_to(commands.data_dir).as_posix()
    other_digest = hashlib.sha256(b"synthetic conflicting original").hexdigest()
    assert store.store_original_file(other_digest, path, "local_fit", len(data * 2), "test")
    assert recover_fit_intents(store).outcomes == (
        FitRecoveryOutcome(1, "recovered"),
        FitRecoveryOutcome(2, "unresolved", "invalid_original_metadata"),
        FitRecoveryOutcome(3, "recovered"),
    )
    assert recover_fit_intents(store).outcomes == (
        FitRecoveryOutcome(1, "already_complete"),
        FitRecoveryOutcome(2, "unresolved", "invalid_original_metadata"),
        FitRecoveryOutcome(3, "already_complete"),
    )
    assert counts(store) == (3, 3, 2, 2, 2)
    with store.connection() as db:
        assert db.execute(
            "SELECT sha256 FROM original_files WHERE relative_path=?", (path,),
        ).fetchone()[0] == other_digest


def test_unexpected_database_integrity_error_still_aborts_recovery(live_fixture, monkeypatch):
    commands, _, _ = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    with commands.store.connection() as db:
        db.execute("""CREATE TRIGGER synthetic_failure BEFORE INSERT ON original_files
                      BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END""")
    with pytest.raises(LiveFitError, match="could not be verified"):
        recover_fit_intents(commands.store)
    assert counts(commands.store) == (1, 0, 0, 0, 0)


def test_identical_summary_refresh_invalidates_pending_snapshot(live_fixture, monkeypatch):
    commands, _, _ = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    monkeypatch.setattr("coaching.storage.utc_now", lambda: "2099-01-01T00:00:00+00:00")
    commands.store.upsert_source("coros", PAIR["labelId"], PAIR, sport="100")
    assert recover_fit_intents(commands.store).outcomes == (
        FitRecoveryOutcome(1, "unresolved", "source_identity_changed"),
    )
    assert fetch_selected_fit(commands)["status"] == "downloaded"
    assert counts(commands.store) == (2, 1, 1, 1, 1)


@pytest.mark.parametrize("foreign_keys", [0, 1])
@pytest.mark.parametrize("recursive_triggers", [0, 1])
def test_intent_source_alias_and_completion_guards(
    live_fixture, monkeypatch, foreign_keys, recursive_triggers,
):
    commands, _, _ = live_fixture
    store = commands.store
    interrupt(monkeypatch, commands, "after_promotion")
    store.upsert_source("strava", PAIR["labelId"], {})
    # Use a bare SQLite connection to test the guards independently of Store settings.
    with store.connection() as db:
        source_id = db.execute("SELECT source_record_id FROM live_fit_intents").fetchone()[0]
        alias_id = db.execute("SELECT id FROM source_records WHERE provider='strava'").fetchone()[0]
    with closing(sqlite3.connect(store.path, isolation_level=None)) as db:
        db.execute(f"PRAGMA foreign_keys={foreign_keys}")
        db.execute(f"PRAGMA recursive_triggers={recursive_triggers}")
        for sql, params in (
            ("UPDATE OR REPLACE source_records SET provider='coros' WHERE id=?", (alias_id,)),
            ("UPDATE OR REPLACE source_records SET id=? WHERE id=?", (source_id, alias_id)),
            (
                "INSERT OR REPLACE INTO source_records "
                "(provider, external_id, raw_json, fetched_at) "
                "SELECT provider, external_id, raw_json, fetched_at FROM source_records WHERE id=?",
                (source_id,),
            ),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="FIT intent source key is immutable"):
                db.execute(sql, params)
        assert db.execute("SELECT id, provider FROM source_records ORDER BY id").fetchall() == [
            (source_id, "coros"), (alias_id, "strava"),
        ]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []

        assert recover_fit_intents(store).outcomes == (FitRecoveryOutcome(1, "recovered"),)
        completion = db.execute("SELECT * FROM live_fit_intent_completions").fetchall()
        assert len(completion) == 1
        for sql in (
            "UPDATE OR REPLACE live_fit_intent_completions SET sha256=sha256",
            "DELETE FROM live_fit_intent_completions",
            """INSERT OR REPLACE INTO live_fit_intent_completions
               SELECT * FROM live_fit_intent_completions""",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="FIT intent completion is immutable"):
                db.execute(sql)
        assert db.execute("SELECT * FROM live_fit_intent_completions").fetchall() == completion
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_unknown_bytes_and_response_remain_unassociated(live_fixture):
    commands, _, data = live_fixture
    commands.fit()  # Private raw response without an intent is not proof for recovery.
    path = fit_path(commands, data)
    path.touch(mode=0o600)
    path.write_bytes(data)
    assert not recover_fit_intents(commands.store).outcomes
    assert counts(commands.store) == (0, 0, 0, 0, 0)
    assert path.read_bytes() == data


def test_recovery_namespace_swap_aborts_transaction(live_fixture, monkeypatch):
    commands, _, _ = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    raw = commands.data_dir / "raw"

    def swap(stage):
        if stage == "during_completion":
            raw.rename(raw.with_name("old-raw"))
            raw.mkdir(mode=0o700)

    monkeypatch.setattr(live_fit, "_checkpoint", swap)
    with pytest.raises(LiveFitError, match="directory changed or is unsafe"):
        recover_fit_intents(commands.store)
    assert counts(commands.store) == (1, 0, 0, 0, 0)


@pytest.mark.parametrize('replace_download', [False, True])
def test_url_recovery_requires_receipt_for_exact_download(
    live_fixture, monkeypatch, replace_download,
):
    import httpx
    from test_download_security import public_resolver

    from coaching.coros_commands import CorosCommandError
    from coaching.downloads import download_fit

    commands, _, data = live_fixture
    url = 'https://files.example.test/synthetic.fit'
    commands.invoke = lambda _: {'structuredContent': {'files': [{'downloadUrl': url}]}}

    def offline_download(value, path, hosts, **options):
        receipt = download_fit(
            value, path, hosts, resolver=public_resolver,
            test_transport=httpx.MockTransport(lambda _: httpx.Response(200, content=data)),
            **options,
        )
        if replace_download:
            path.write_bytes(data + data)
        return receipt

    monkeypatch.setattr('coaching.coros_fit.download_fit', offline_download)
    options = {'direct': False, 'allowed_hosts': {'files.example.test'}}
    if replace_download:
        with pytest.raises(CorosCommandError, match='could not be verified'):
            fetch_selected_fit(commands, **options)
        assert counts(commands.store) == (0, 0, 0, 0, 0)
        return
    interrupt(monkeypatch, commands, 'after_promotion', **options)
    monkeypatch.setattr('coaching.coros_fit.download_fit', lambda *a, **k: pytest.fail('network'))
    assert recover_fit_intents(commands.store).outcomes == (FitRecoveryOutcome(1, 'recovered'),)


def test_intents_cannot_be_replaced_updated_or_deleted(live_fixture, monkeypatch):
    commands, _, _ = live_fixture
    interrupt(monkeypatch, commands, "after_promotion")
    for sql in (
        "UPDATE live_fit_intents SET acquired_at='changed'",
        "DELETE FROM live_fit_intents",
        "INSERT OR REPLACE INTO live_fit_intents SELECT * FROM live_fit_intents",
        "DELETE FROM source_records",
    ):
        with commands.store.connection() as db, pytest.raises(sqlite3.IntegrityError):
            db.execute(sql)
    for options in ({"limit": 21}, {"limit": True}, {"cursor": -1}, {"cursor": 2**63}):
        with pytest.raises(ValueError, match="invalid FIT recovery"):
            recover_fit_intents(commands.store, **options)
