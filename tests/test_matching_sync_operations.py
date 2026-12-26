"""Matching integration with scheduler, CLI locking, and schema migration."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from functools import partial
from threading import Event
from types import SimpleNamespace

import pytest
from _matching_support import TITLE, links, pair, strava
from _matching_support import local as local

from coaching import match_work, provider_jobs, storage
from coaching.cli import main
from coaching.locks import exclusive_lock
from coaching.match_work import drain_matching
from coaching.storage import Store
from coaching.strava_commands import refresh_strava_components, sync_strava
from coaching.sync import Scheduler

NOW = datetime(2025, 1, 2, tzinfo=UTC)


def test_scheduled_sync_isolates_compressed_fit_and_drains_under_cooldown(local, capsys):
    store, _, _, controls, calls = local
    controls['bad_fit'] = True
    directory = store.path.parent
    scheduler = Scheduler(store, directory / '.writer.lock', clock=lambda: NOW)
    settings = SimpleNamespace(data_dir=directory, strava_client_id='synthetic',
                               strava_client_secret='synthetic', token_path=directory / 'unused')
    jobs = provider_jobs.provider_jobs(settings, store, clock=lambda: NOW)
    # Enable only in this ephemeral test database to exercise the due callbacks.
    scheduler.set_enabled('coros', True)
    scheduler.set_enabled('strava', True)
    result = scheduler.run_due(jobs, include_reports=True)
    assert result['matching']['evidence']['unsupported_fit_timestamp'] >= 1
    assert all('matching' not in result[p]['report'] for p in ('strava', 'coros'))
    assert result['strava']['outcome'] == 'ok'
    assert pair(store)['confidence'] == 'high' and links(store) == 0
    with store.connection() as db:
        db.execute("UPDATE match_work SET state='processing', attempts=2 WHERE source_id=1")
    previous = list(calls)
    result = scheduler.run_due(jobs, include_reports=True)
    assert result['strava'] == result['coros'] == 'not_due'
    assert result['matching']['processed'] == 1 and calls == previous
    assert main(['--data-dir', str(directory), 'matches', 'work']) == 0
    out = capsys.readouterr().out
    assert 'unsupported_fit_timestamp' in out and 'first-bad' not in out


def test_schema_12_migration_is_additive_without_unbounded_seeding(tmp_path, monkeypatch):
    store = Store(tmp_path / 'coaching.sqlite3')
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, 'SCHEMA_VERSION', 11)
        store.migrate()
        source = store.upsert_source('strava', '1', {'id': 1})
    store.migrate()
    with store.connection() as db:
        assert db.execute('SELECT count(*) FROM match_work').fetchone()[0] == 0
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 16
    assert drain_matching(store, limit=1, reconcile=True)['processed'] == 1
    with store.connection() as db:
        row = db.execute('SELECT source_id,state,evidence_state FROM match_work').fetchone()
        assert tuple(row) == (source, 'complete', 'no_current_input')


@pytest.mark.parametrize('command', ['drain', 'reconcile'])
def test_matching_cli_cannot_migrate_under_contention(tmp_path, monkeypatch, capsys, command):
    store = Store(tmp_path / 'coaching.sqlite3')
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, 'SCHEMA_VERSION', 11)
        store.migrate()
    args = ['--data-dir', str(tmp_path), 'matches', command]
    assert main([*args, '--limit', '21']) == 1
    capsys.readouterr()
    entered, release = Event(), Event()

    def hold():
        with exclusive_lock(tmp_path / '.writer.lock'):
            entered.set()
            assert release.wait(5)

    with ThreadPoolExecutor() as pool:
        worker = pool.submit(hold)
        try:
            assert entered.wait(5)
            assert main(args) == 0
            assert json.loads(capsys.readouterr().out) == {'stop': 'locked'}
            with store.connection() as db:
                assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 11
        finally:
            release.set()
        worker.result()
    assert main(args) == 0
    with store.connection() as db:
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 16


def test_schema11_terminal_streams_stay_invalid_after_reset(local, monkeypatch):
    from coaching.strava_commands import reset_strava_components

    store, client, _, controls, _ = local
    legacy = Store(store.path.with_name('legacy.sqlite3'))
    lock = partial(exclusive_lock, store.path.parent / '.writer.lock')
    with monkeypatch.context() as old:
        old.setattr(storage, 'SCHEMA_VERSION', 11)
        legacy.migrate()
    strava(legacy, client)
    controls['stream_status'] = 404
    refresh_strava_components(client, legacy, source_ids=[1], components=['streams'], lock=lock)
    legacy.migrate()
    reset_strava_components(legacy, source_ids=[1], components=['streams'], lock=lock)
    assert drain_matching(legacy, reconcile=True)['evidence'] == {'no_current_input': 1}
    with legacy.connection() as db:
        old_id = db.execute("SELECT fetch_id FROM strava_last_good_fetches "
                            "WHERE component='streams'").fetchone()[0]
        db.execute("DELETE FROM strava_last_good_fetches WHERE component='streams'")
        db.execute("INSERT INTO strava_last_good_fetches VALUES (1,'streams',?)", (old_id,))
        assert db.execute('SELECT count(*) FROM match_strava_head').fetchone()[0] == 0
        db.execute("DELETE FROM strava_last_good_fetches WHERE component='streams'")
    controls['stream_status'] = 200
    result = sync_strava(client, legacy, drain_only=True, lock=lock)
    assert result['matching']['evidence'] == {'detailed': 1}
    with legacy.connection() as db:
        assert db.execute('SELECT count(*) FROM match_strava_invalidations').fetchone()[0] == 0


def test_scheduler_one_budget_and_local_error_isolation(local, monkeypatch):
    store, _, _, _, _ = local
    directory = store.path.parent
    scheduler = Scheduler(store, directory / '.writer.lock', clock=lambda: NOW)
    scheduler.set_enabled('coros', True)
    scheduler.set_enabled('strava', True)
    for i in range(100, 110):
        store.upsert_source('strava', str(i), {'id': i})
    step = match_work._step

    def fail_one(namespace, job):
        if job['source_id'] == 1:
            raise RuntimeError(TITLE)
        return step(namespace, job)

    monkeypatch.setattr(match_work, '_step', fail_one)
    settings = SimpleNamespace(data_dir=directory, strava_client_id='synthetic',
                               strava_client_secret='synthetic', token_path=directory / 'unused')
    jobs = provider_jobs.provider_jobs(settings, store, clock=lambda: NOW)
    result = scheduler.run_due(jobs, include_reports=True)
    assert result['matching']['admitted'] == 8 and result['matching']['more']
    assert result['matching']['errors'] == 1 and result['matching']['processed'] == 7
    assert TITLE not in json.dumps(result)
    assert all(result[p]['outcome'] == 'ok' for p in jobs)
    assert all(scheduler.status()[p]['retry_count'] == 0 for p in jobs)
    monkeypatch.setattr(match_work, 'drain_matching', lambda *_: {'stop': 'storage_unavailable'})
    result = scheduler.run_due(jobs, include_reports=True)
    assert result == {'coros': 'not_due', 'strava': 'not_due',
                      'matching': {'stop': 'storage_unavailable'}}


def test_manual_local_failure_cannot_replace_provider_failure(local, monkeypatch):
    store, client, _, controls, _ = local
    controls['discovery_status'] = 500

    def fail(_):
        raise RuntimeError(TITLE)

    monkeypatch.setattr(match_work, 'drain_matching', fail)
    report = strava(store, client)
    assert report['provider_failure'] and report['matching'] == {'stop': 'processing_error'}
    assert TITLE not in json.dumps(report)


def test_evidence_cli_checks_bounds_and_lock_before_migration(tmp_path, monkeypatch, capsys):
    store = Store(tmp_path / 'coaching.sqlite3')
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, 'SCHEMA_VERSION', 11)
        store.migrate()
    args = ['--data-dir', str(tmp_path), 'evidence', 'buildlocal', '1', '--strava-snapshot']
    with pytest.raises(SystemExit):
        main([*args, '9223372036854775808'])
    capsys.readouterr()
    with exclusive_lock(tmp_path / '.writer.lock'), ThreadPoolExecutor() as pool:
        assert pool.submit(main, [*args, '1']).result(timeout=5) == 1
        assert 'Local review failed' in capsys.readouterr().err
    with store.connection() as db:
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 11
