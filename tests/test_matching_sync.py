"""Synthetic acquisition-to-review coverage: no real credentials or provider traffic."""

import base64
import json
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from functools import partial
from threading import Event
from types import SimpleNamespace

import httpx
import pytest
from test_coros_commands import TOOLS
from test_match_suggestions import promote_summary
from test_normalized_evidence import START, definition, stream, workout_fit
from test_storage_safety import _fit_crc

from coaching import match_service, match_work, provider_jobs, storage
from coaching.cli import main
from coaching.coros_commands import CorosCommands
from coaching.coros_queue import sync_coros
from coaching.locks import exclusive_lock
from coaching.match_decisions import review
from coaching.match_output import current_listing
from coaching.match_work import drain_matching
from coaching.match_work_schema import DIRTY
from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient
from coaching.strava_commands import refresh_strava_components, sync_strava
from coaching.sync import Scheduler

NOW = datetime(2025, 1, 2, tzinfo=UTC)
LABEL = 'synthetic-private-coros-label'
TITLE = 'synthetic-private-workout-title'
REMOTE_ID = 7891234567


def ride_fit():
    stamp = 1104624000
    u32, u8, enum = (4, 0x86), (1, 0x02), (1, 0x00)
    data = definition(0, 20, [(253, *u32), (5, *u32), (3, *u8)])
    data += definition(1, 21, [(253, *u32), (0, *enum), (1, *enum)])
    data += definition(2, 18, [(2, *u32), (253, *u32), (7, *u32), (8, *u32),
                              (9, *u32), (5, *enum), (6, *enum)])
    data += b'\x01' + struct.pack('<IBB', stamp, 0, 0)
    for i in range(121):
        data += b'\x00' + struct.pack('<IIB', stamp + i, i * 500, 120)
    data += b'\x01' + struct.pack('<IBB', stamp + 120, 0, 4)
    data += b'\x02' + struct.pack('<IIIIIBB', stamp, stamp + 120, 120000, 120000, 60000, 2, 7)
    header = struct.pack('<BBHI4s', 14, 0x10, 0x100, len(data), b'.FIT')
    body = header + struct.pack('<H', _fit_crc(header)) + data
    return body + struct.pack('<H', _fit_crc(body))


@pytest.fixture
def local(tmp_path, monkeypatch):
    (tmp_path / 'raw').mkdir(mode=0o700)
    (tmp_path / 'tmp').mkdir(mode=0o700)
    (tmp_path / 'tokens').mkdir(mode=0o700)
    (tmp_path / 'tokens/coros-mcp.json').touch()
    (tmp_path / 'raw/coros-mcp-tools.json').write_text(json.dumps({'tools': TOOLS}))
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    calls = []
    controls = dict(hr=120, stream_status=200, start=START, discovery_status=200, bad_fit=False)
    meta = dict(id=REMOTE_ID, sport_type='Ride', elapsed_time=120, moving_time=120,
                distance=600, trainer=False, name=TITLE)

    def http(request):
        path = request.url.path
        calls.append(path)
        assert request.method == 'GET'
        data = dict(meta, start_date=controls['start'])
        if path.endswith('/athlete/activities'):
            return httpx.Response(controls['discovery_status'], json=[data])
        if path.endswith(f'/activities/{REMOTE_ID}'):
            return httpx.Response(200, json=data)
        assert path.endswith(f'/activities/{REMOTE_ID}/streams')
        values = dict(time=stream(list(range(121))), moving=stream([True] * 121),
                      distance=stream([i * 5 for i in range(121)]),
                      heartrate=stream([controls['hr']] * 121))
        return httpx.Response(controls['stream_status'], json=values)

    tokens = TokenStore(tmp_path / 'tokens/strava.json')
    tokens.save('strava', {'access_token': 'synthetic-private-token', 'expires_at': 9_999_999_999})
    transport = httpx.Client(transport=httpx.MockTransport(http))
    client = StravaClient('fixture', 'fixture', tokens, transport)

    def invoke(operation):
        calls.append(operation.tool_name)
        if operation.tool_name == 'querySportRecords':
            records = ([{'labelId': 'first-bad', 'sportType': 200}] if controls['bad_fit'] else [])
            return {'structuredContent': {'activities': [*records,
                    {'labelId': LABEL, 'sportType': 200}]}}
        assert operation.tool_name == 'downloadActivityFitFiles'
        label = operation.arguments['labelId']
        data = workout_fit(developer_clock='compressed') if label == 'first-bad' else ride_fit()
        return {'content': [{'type': 'resource', 'resource': {
            'mimeType': 'application/octet-stream', 'blob': base64.b64encode(data).decode(),
        }}]}

    monkeypatch.setattr(provider_jobs, 'StravaClient', lambda *args: client)
    monkeypatch.setattr(provider_jobs, 'invoke_coros_operation',
                        lambda _, operation, **kw: invoke(operation))
    return store, client, invoke, controls, calls


def strava(store, client):
    return sync_strava(client, store, after=1735516800, before=1735776000,
                       lock=partial(exclusive_lock, store.path.parent / '.writer.lock'))


def coros(store, invoke):
    commands = CorosCommands(store.path.parent, store, invoke)
    return sync_coros(commands, start=date(2025, 1, 1), end=date(2025, 1, 2))


def pair(store):
    return current_listing(store)['assessments'][0]


def links(store):
    with store.connection() as db:
        return db.execute('SELECT count(*) FROM source_links').fetchone()[0]


@pytest.mark.parametrize('first', ['strava', 'coros'])
def test_manual_arrival_orders_produce_detailed_current_suggestion(local, first, capsys):
    store, client, invoke, _, _ = local
    jobs = dict(strava=lambda: strava(store, client), coros=lambda: coros(store, invoke))
    second = 'strava' if first == 'coros' else 'coros'
    assert jobs[first]()['matching']['processed'] == 1
    assert current_listing(store)['assessments'] == []
    assert jobs[second]()['matching']['assessments'] >= 1
    assert pair(store)['confidence'] == 'high'
    assert pair(store)['assessment_status'] == 'current' and not pair(store)['provisional']
    assert links(store) == 0
    assert main(['--data-dir', str(store.path.parent), 'matches', 'list']) == 0
    out = capsys.readouterr().out
    assert all(secret not in out for secret in (LABEL, TITLE, str(REMOTE_ID), 'snapshot', 'sha256'))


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


def test_refresh_rejection_and_loss_of_current_head(local, monkeypatch):
    store, client, invoke, controls, _ = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    ident = original['id']
    receipt = review(store, 'reject', ident, apply=review(store, 'reject', ident)['preview_token'])
    lock = partial(exclusive_lock, store.path.parent / '.writer.lock')
    with store.connection() as db:
        source = db.execute("SELECT id FROM source_records WHERE provider='strava'").fetchone()[0]

    def refresh(kind='streams'):
        return refresh_strava_components(client, store, source_ids=[source], components=[kind],
                                         lock=lock)

    refresh()
    assert pair(store)['decision']['prior_rejection_id'] == receipt['decision_id']
    assert pair(store)['decision']['status'] == 'rejected'
    monkeypatch.setattr(match_service, 'RULES_VERSION', 'local-match-v2')
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store, reconcile=True)
    assert pair(store)['decision']['status'] == 'rejected'
    controls['hr'] = 123
    refresh()
    assert pair(store)['decision']['status'] == 'reopened_evidence_changed'
    controls['stream_status'] = 404
    refresh()
    item = pair(store)
    assert item['provisional'] and item['assessment_status'] == 'current'
    assert any(e['status'] == 'no_current_input' for e in item['evidence'])
    controls['start'] = '2025-01-01T00:20:00+00:00'
    refresh('detail')
    assert pair(store)['provisional'] and links(store) == 0


def test_preexisting_reconcile_cursor_and_failed_discovery(local, monkeypatch):
    store, client, invoke, controls, _ = local
    with monkeypatch.context() as before:
        before.setattr('coaching.match_work.enabled', lambda db: False)
        strava(store, client)
        coros(store, invoke)
    with store.connection() as db:
        db.execute('DELETE FROM match_work')  # Model existing, unqueued schema-11 inputs.
    first = drain_matching(store, limit=1, reconcile=True)
    assert first['reconcile'] == {'scanned': 1, 'more': True}
    store = Store(store.path)
    second = drain_matching(store, limit=1, reconcile=True)
    assert second['reconcile'] == {'scanned': 1, 'more': False}
    assert pair(store)['confidence'] == 'high'
    with store.connection() as db:
        db.execute("UPDATE match_work SET state='processing', attempts=3 WHERE source_id=1")
        db.execute("UPDATE match_work SET state='processing', attempts=1 WHERE source_id=2")
    controls['discovery_status'] = 500
    result = sync_strava(client, store, after=1735516801, before=1735776000,
                         lock=partial(exclusive_lock, store.path.parent / '.writer.lock'))
    assert result['provider_failure'] and result['matching']['exhausted'] == 1
    assert result['matching']['processed'] == 1
    assert pair(store)['assessment_status'] == 'stale' and links(store) == 0


def test_schema_12_migration_is_additive_without_unbounded_seeding(tmp_path, monkeypatch):
    store = Store(tmp_path / 'coaching.sqlite3')
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, 'SCHEMA_VERSION', 11)
        store.migrate()
        source = store.upsert_source('strava', '1', {'id': 1})
    store.migrate()
    with store.connection() as db:
        assert db.execute('SELECT count(*) FROM match_work').fetchone()[0] == 0
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 13
    assert drain_matching(store, limit=1, reconcile=True)['processed'] == 1
    with store.connection() as db:
        row = db.execute('SELECT source_id,state,evidence_state FROM match_work').fetchone()
        assert tuple(row) == (source, 'complete', 'no_current_input')


def test_known_pair_cursor_resumes_outside_search_window(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    first = pair(store)
    with store.connection() as db:
        ids = dict(db.execute('SELECT provider,id FROM source_records'))
        source, old_peer = ids['strava'], ids['coros']
    remote = {'labelId': 'unanchored-peer', 'sportType': 200}
    new_peer = store.upsert_source('coros', remote['labelId'], remote, sport='200')
    with store.connection() as db:
        a = match_service._input(db, source, 'strava')
        b = match_service._input(db, new_peer, 'coros')
        match_service._save(db, source, new_peer, a, b, {})
        db.execute("UPDATE match_work SET state='complete' WHERE source_id=?", (new_peer,))
        db.execute(DIRTY.format(source='?'), (source,))
    monkeypatch.setattr(match_work, 'PAIR_PAGE', 1)
    assert drain_matching(store, limit=1)['more']
    with store.connection() as db:
        row = db.execute('SELECT state,pair_cursor FROM match_work WHERE source_id=?',
                         (source,)).fetchone()
        assert tuple(row) == ('partial', old_peer)
    with monkeypatch.context() as timer:
        ticks = iter((0, 4))
        clock = type('Clock', (), {'monotonic': staticmethod(ticks.__next__)})
        timer.setattr(match_work, 'time', clock)
        report = drain_matching(Store(store.path), limit=1)
        assert report['stop'] == 'time_budget' and report['more']
    drain_matching(Store(store.path))
    items = current_listing(store)['assessments']
    assert len(items) == 2
    old = next(item for item in items if {item['source_id'], item['candidate_id']} == {
        first['source_id'], first['candidate_id'],
    })
    assert old['confidence'] == 'high' and old['assessment_status'] == 'current'
    assert next(i for i in items if i is not old)['assessment_status'] == 'withdrawn'
    assert links(store) == 0


def test_default_candidate_overflow_invalidates_original_before_drain(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    assert original['confidence'] == 'high'
    with store.connection() as db:
        strava_id = db.execute("SELECT id FROM source_records "
                               "WHERE provider='strava'").fetchone()[0]
    start = datetime.fromisoformat(START)
    for seconds in range(301, 317):
        key = str(seconds)
        source = store.upsert_source('strava', key, {'id': seconds})
        promote_summary(store, source, 'strava', key,
                        started_at_utc=(start + timedelta(seconds=seconds)).isoformat(),
                        sport='Ride')
    for _ in range(10):
        if not drain_matching(store, limit=20)['more']:
            break
    else:
        pytest.fail('local work did not converge')
    assert current_listing(store, source=strava_id)['assessments'][0]['confidence'] == 'high'
    challenger = store.upsert_source('coros', 'challenger',
                                     {'labelId': 'challenger', 'sportType': 2}, sport='2')
    promote_summary(store, challenger, 'coros', 'challenger',
                    started_at_utc=(start + timedelta(seconds=299)).isoformat(), sport='cycling')
    assert current_listing(store, source=strava_id)['assessments'][0][
        'assessment_status'] == 'stale'
    with store.connection() as db:
        record = match_service._input(db, challenger, 'coros')
        selected, capped = match_service._pool(db, challenger, 'coros',
                                               record.data['start'], None, 16)
        assert len(selected) == 16 and capped and strava_id not in selected
    assert drain_matching(store, limit=1)['more']
    assert current_listing(store, source=strava_id)['assessments'][0][
        'assessment_status'] == 'stale'
    for _ in range(10):
        if not drain_matching(store, limit=20)['more']:
            break
    items = current_listing(store, source=strava_id)['assessments']
    assert not any(i['confidence'] == 'high' and i['assessment_status'] == 'current' for i in items)
    assert all(i['assessment_status'] != 'stale' for i in items)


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
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 13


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


def test_manual_narrow_assessment_and_third_party_links(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    third = store.upsert_source('coros', 'third', {'labelId': 'third', 'sportType': 200},
                                sport='200')
    drain_matching(store)
    item = pair(store)
    narrow, = match_service.assess(store, item['source_id'], limit=1)['assessments']
    assert narrow['id'] != item['id'] and pair(store)['id'] == item['id']
    with store.connection() as db:
        activity = db.execute("INSERT INTO activities(sport_class,created_at) VALUES ('cycling',?) "
                              'RETURNING id', (START,)).fetchone()[0]
        db.execute('INSERT INTO source_links VALUES (?,?,?)', (third, activity, START))
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store)
    assert pair(store)['assessment_status'] == 'current'
    with store.connection() as db:
        db.execute('DELETE FROM source_links WHERE source_record_id=?', (third,))
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store)
    assert pair(store)['assessment_status'] == 'current'


def test_reconcile_preserves_work_and_generation_finishes_partial_then_retries(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    source = 1
    with store.connection() as db:
        revision = match_work.generation(db)
        db.execute("UPDATE match_work SET state='partial', pair_cursor=99, pair_through=99, "
                   'generation=? WHERE source_id=1', (revision,))
        db.execute("UPDATE match_work SET state='processing', attempts=2 WHERE source_id=2")
        match_work._seed(db, 2)
        match_work._seed(db, 2)
        assert [tuple(row) for row in db.execute(
            'SELECT state,attempts,pair_cursor FROM match_work ORDER BY source_id'
        )] == [('partial', 0, 99), ('processing', 2, 0)]
    store.upsert_source('strava', '456', {'id': 456})
    calls = []
    known = match_work._known

    def capture(db, current, cursor, through):
        calls.append((current, cursor))
        return known(db, current, cursor, through)

    monkeypatch.setattr(match_work, '_known', capture)
    for _ in range(5):
        if not drain_matching(Store(store.path))['more']:
            break
    cursors = [cursor for ident, cursor in calls if ident == source]
    assert cursors[:2] == [99, 0]
    assert any(i['assessment_status'] == 'current' for i in current_listing(store)['assessments'])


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


def test_refresh_and_pending_both_advance_under_eight_arrivals_per_run(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    target = {pair(store)['source_id'], pair(store)['candidate_id']}
    with store.connection() as db:
        original = match_work.generation(db)
    for batch in range(5):
        for i in range(8):
            key = str(100 + 8 * batch + i)
            store.upsert_source('strava', key, {'id': int(key)})
        report = drain_matching(Store(store.path))
        assert report['admitted'] == 8 and 2 <= report['refresh_admitted'] <= 4
        assert report['more']
        with store.connection() as db:
            rows = db.execute('SELECT source_id,generation FROM match_work').fetchall()
            assert all(row[1] > original for row in rows if row[0] in target)
            assert sum(row[1] > 0 for row in rows if row[0] not in target) >= 4 * (batch + 1)


def test_later_known_pages_run_during_unrelated_revisions(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    peers = []
    for i in range(3):
        label = f'fixture-peer-{i}'
        peers.append(store.upsert_source('coros', label, {'labelId': label, 'sportType': 200},
                                         sport='200'))
    with store.connection() as db:
        for peer in peers:
            match_service._save(db, 1, peer, match_service._input(db, 1, 'strava'),
                                match_service._input(db, peer, 'coros'), {})
        db.execute(DIRTY.format(source='?'), (1,))
    monkeypatch.setattr(match_work, 'PAIR_PAGE', 1)
    cursors = []
    known = match_work._known

    def capture(db, source, cursor, through):
        if source == 1:
            cursors.append(cursor)
        return known(db, source, cursor, through)

    monkeypatch.setattr(match_work, '_known', capture)
    for tick in range(32):
        key = str(800 + tick)
        store.upsert_source('strava', key, {'id': int(key)})
        drain_matching(Store(store.path), limit=1)
        if len(cursors) == 4:
            break
    assert cursors == [0, 2, *peers[:2]]
    with store.connection() as db:
        row = db.execute('SELECT state,generation FROM match_work WHERE source_id=1').fetchone()
        assert row['state'] == 'complete' and row['generation'] < match_work.generation(db)


def test_reconcile_unchanged_unverified_fit_does_not_churn_pool(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    with store.connection() as db:
        path = db.execute('SELECT relative_path FROM original_files').fetchone()[0]
        start = match_work.generation(db)
    (store.path.parent / path).unlink()
    assert drain_matching(store, reconcile=True)['evidence']['unverified_fit'] >= 1
    with store.connection() as db:
        revision = match_work.generation(db)
        assert revision == start + 1
    normalize = match_work._normalize

    def observe(db, namespace, source, provider):
        if provider == 'coros':
            assert match_service._input(db, source, provider).normalized is None
        return normalize(db, namespace, source, provider)

    monkeypatch.setattr(match_work, '_normalize', observe)
    for _ in range(5):
        assert drain_matching(store, reconcile=True)['evidence']['unverified_fit'] == 1
        with store.connection() as db:
            assert match_work.generation(db) == revision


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


def test_legacy_marker_store_writes_invalidate_third_party_pair(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    main_pair = {pair(store)['source_id'], pair(store)['candidate_id']}
    # Keep the marker's source distinct from both endpoints of the published pair.
    third = store.upsert_source('coros', 'third-marker',
                                {'labelId': 'third-marker', 'sportType': 2}, sport='2')
    promote_summary(store, third, 'coros', 'third-marker', started_at_utc=START, sport='cycling')
    drain_matching(store)

    def original():
        return next(i for i in current_listing(store)['assessments']
                    if {i['source_id'], i['candidate_id']} == main_pair)

    assert original()['assessment_status'] == 'current'
    key = 'coros:fit:third-marker:200'
    for value in ({'status': 'downloaded'}, {'status': 'fixture-update'}):
        store.set_state(key, value)
        assert original()['assessment_status'] == 'stale'
        drain_matching(store)
        assert original()['assessment_status'] == 'current'
    with store.connection() as db:
        revision = match_work.generation(db)
        db.execute('DELETE FROM state WHERE key=?', (key,))
        assert match_work.generation(db) == revision + 1
    assert original()['assessment_status'] == 'stale'
