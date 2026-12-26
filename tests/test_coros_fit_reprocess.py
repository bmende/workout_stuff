import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pytest
from test_coros_fit_delivery import PAIR, embedded_fit
from test_coros_fit_delivery import live as delivery_fixture
from test_coros_maintenance import changed_fit, cli, rows
from test_fit_recovery import Interrupted

from coaching.coros_commands import CorosCommandError, _private_response
from coaching.coros_fit import fetch_selected_fit
from coaching.coros_fit_reprocess import FitReprocessError, reprocess_fit
from coaching.coros_queue import sync_coros
from coaching.live_fit import recover_fit_intents
from coaching.locks import ProcessLocked, exclusive_lock

TOOL = 'downloadActivityFitFiles'
FETCHED = 1700000000
FETCHED_ISO = '2023-11-14T22:13:20+00:00'
KEY = 'coros:fit_request:synthetic:100'


@pytest.fixture
def retained(tmp_path, monkeypatch):
    commands, _, data = delivery_fixture.__wrapped__(tmp_path)
    commands.invoke = lambda _: {'activities': [PAIR]}
    commands.history(date(2024, 1, 1), date(2024, 1, 1))
    with commands.store.connection() as db:
        db.execute("UPDATE coros_fit_jobs SET state='blocked', attempts=3, reason='schema'")
    with monkeypatch.context() as patch:
        patch.setattr('coaching.coros_commands.time.time', lambda: FETCHED)
        provenance = _private_response(
            tmp_path, TOOL, {}, {**PAIR, 'limit': 1}, embedded_fit(data),
        )
    commands.store.set_state(KEY, {'status': 'available', 'provenance': provenance})
    commands.store.set_state('coros:fit_quota', {'synthetic': 'unchanged'})
    return commands, provenance, data


def _deny(*args, **kwargs):
    pytest.fail('offline replay attempted provider access or quota admission')


def test_cli_reprocess_keeps_original_observation_and_completes_job(retained, monkeypatch, capsys):
    commands, provenance, data = retained
    store = commands.store
    path = commands.data_dir / provenance['path']
    content = path.read_bytes()
    original_stat = path.stat()
    state = rows(store, "SELECT * FROM state WHERE key LIKE 'coros:fit_%' ORDER BY key")
    monkeypatch.setattr('coaching.coros_maintenance_cli.CorosCommands.connected', _deny)
    monkeypatch.setattr('coaching.coros_commands.reserve_fit', _deny)
    monkeypatch.setattr('coaching.coros_fit.download_fit', _deny)

    assert cli(commands.data_dir, 'reprocess-fit', '1', '--response', provenance['sha256']) == 0
    assert json.loads(capsys.readouterr().out) == {'source_id': 1, 'status': 'reprocessed'}
    assert rows(store, 'SELECT state, attempts, reason FROM coros_fit_jobs') == [
        ('completed', 3, None),
    ]
    assert rows(store, "SELECT * FROM state WHERE key LIKE 'coros:fit_%' ORDER BY key") == state
    assert path.read_bytes() == content and path.stat().st_mtime_ns == original_stat.st_mtime_ns
    digest = hashlib.sha256(data).hexdigest()
    assert (commands.data_dir / 'raw' / f'{digest}.fit').read_bytes() == data
    assert rows(store, 'SELECT sha256, acquired_at FROM original_files') == [(digest, FETCHED_ISO)]
    acquired, encoded, response_digest, parser = rows(
        store, 'SELECT acquired_at, reprocess_provenance_json, response_sha256, parser_version '
        'FROM live_fit_intents',
    )[0]
    proof = json.loads(encoded)
    assert proof == {'kind': 'retained_response', 'fetched_at_epoch_seconds': FETCHED,
                     'processed_at': proof['processed_at'],
                     'observation_ref': provenance['observation_id']}
    assert acquired == FETCHED_ISO and response_digest == provenance['sha256']
    assert proof['processed_at'] > acquired and parser.startswith('strict-fit-v1/')
    assert rows(store, 'SELECT source_id, sha256, intent_id FROM live_fit_current') == [
        (1, digest, 1),
    ]


def _repoint(commands, payload, *, encoded=None):
    directory = commands.data_dir / 'raw/coros-mcp'
    if encoded is None:
        encoded = json.dumps(payload).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    observation_id = payload.get('observation_id')
    suffix = f'-{observation_id}' if observation_id is not None else ''
    name = f'{FETCHED}-{TOOL}-{digest[:16]}{suffix}.json'
    path = directory / name
    path.touch(mode=0o600)
    path.write_bytes(encoded)
    commands.store.set_state(KEY, {'status': 'available', 'provenance': {
        'path': f'raw/coros-mcp/{name}', 'sha256': digest,
        **({'observation_id': observation_id} if observation_id is not None else {}),
    }})
    return digest


@pytest.mark.parametrize(('damage', 'reason'), [
    ('missing_timestamp', 'invalid_response_fetch_timestamp'),
    ('wrong_timestamp_type', 'invalid_response_fetch_timestamp'),
    ('request', 'invalid_response_request'),
    ('tool', 'invalid_response_request'),
    ('response_identity', 'invalid_response_delivery'),
    ('url', 'response_not_embedded'),
    ('fit_crc', 'invalid_fit'),
    ('digest', 'response_digest_mismatch'),
    ('unsafe_path', 'invalid_response_reference'),
    ('symlink', 'response_unsafe_file'),
])
def test_fail_closed_on_bad_evidence(retained, damage, reason):
    commands, provenance, data = retained
    path = commands.data_dir / provenance['path']
    payload = json.loads(path.read_bytes())
    if damage == 'digest':
        path.write_bytes(path.read_bytes() + b' ')
    elif damage == 'unsafe_path':
        commands.store.set_state(KEY, {'status': 'available', 'provenance': {
            **provenance, 'path': '../synthetic-private-sentinel',
        }})
    elif damage == 'symlink':
        other = path.with_suffix('.saved')
        path.rename(other)
        path.symlink_to(other.name)
    else:
        if damage == 'missing_timestamp':
            del payload['acquired_at']
        elif damage == 'wrong_timestamp_type':
            payload['acquired_at'] = True
        elif damage == 'request':
            payload['arguments']['labelId'] = 'another-activity'
        elif damage == 'tool':
            payload['tool'] = 'queryActivityFitFileDownloadUrls'
        elif damage == 'response_identity':
            payload['response']['sportType'] = 200
        elif damage == 'url':
            payload['response'] = {'structuredContent': {'files': [
                {'downloadUrl': 'https://example.test/synthetic'},
            ]}}
        elif damage == 'fit_crc':
            payload['response'] = embedded_fit(data[:-1] + bytes([data[-1] ^ 1]))
        _repoint(commands, payload)
    with pytest.raises(FitReprocessError, match=f'^{reason}$'):
        reprocess_fit(commands.store, 1)
    assert rows(commands.store, 'SELECT id FROM live_fit_intents') == []
    assert rows(commands.store, 'SELECT state, attempts FROM coros_fit_jobs') == [('blocked', 3)]


def test_replay_rejects_unrelated_source_and_cli_does_not_echo(retained, capsys):
    commands, _, _ = retained
    with pytest.raises(FitReprocessError, match='source_identity_mismatch'):
        reprocess_fit(commands.store, 2)
    assert cli(commands.data_dir, 'reprocess-fit', '1', '--response', '/synthetic-secret') == 2
    assert capsys.readouterr().err == 'invalid_arguments\n'
    assert cli(commands.data_dir, 'reprocess-fit', '1', '--response', 'a' * 64) == 1
    assert capsys.readouterr().err == 'response_not_latest\n'


def _interrupt_reprocess(monkeypatch, store, stage):
    def fail(point):
        if point == stage:
            raise Interrupted

    with monkeypatch.context() as patch:
        patch.setattr('coaching.live_fit._checkpoint', fail)
        with pytest.raises(Interrupted):
            reprocess_fit(store, 1)


def test_recovery_uses_same_intent_and_original_timestamp(retained, monkeypatch):
    commands, _, data = retained
    store = commands.store
    _interrupt_reprocess(monkeypatch, store, 'after_intent_commit')
    query = 'SELECT acquired_at, reprocess_provenance_json FROM live_fit_intents'
    intent = rows(store, query)
    assert intent[0][0] == FETCHED_ISO
    assert rows(store, 'SELECT state FROM coros_fit_jobs') == [('blocked',)]
    assert not (commands.data_dir / 'raw' / f'{hashlib.sha256(data).hexdigest()}.fit').exists()
    assert recover_fit_intents(store).outcomes[0].status == 'recovered'
    assert rows(store, query) == intent
    assert rows(store, 'SELECT acquired_at FROM original_files') == [(FETCHED_ISO,)]
    assert rows(store, 'SELECT state, attempts FROM coros_fit_jobs') == [('completed', 3)]


def test_older_response_and_interrupted_replay_do_not_replace_newer_head(retained, monkeypatch):
    commands, old_ref, data = retained
    store = commands.store
    _interrupt_reprocess(monkeypatch, store, 'after_promotion')
    store.set_state('coros:fit_quota', {'reservations': [], 'high_water': 0})
    commands.invoke = lambda _: embedded_fit(changed_fit(data))
    live = fetch_selected_fit(commands)
    head = [(2, live['sha256'])]
    assert rows(store, 'SELECT intent_id, sha256 FROM live_fit_current') == head
    with pytest.raises(FitReprocessError, match='response_not_latest'):
        reprocess_fit(store, 1, response=old_ref['sha256'])
    assert recover_fit_intents(store).outcomes[0].reason == 'current_fit_exists'
    assert rows(store, 'SELECT intent_id, sha256 FROM live_fit_current') == head
    assert rows(store, 'SELECT reprocess_provenance_json FROM live_fit_intents WHERE id=2') == [
        (None,),
    ]


def test_newer_saved_response_supersedes_interrupted_replay_even_with_same_fit_bytes(
    retained, monkeypatch,
):
    commands, old, data = retained
    store = commands.store
    _interrupt_reprocess(monkeypatch, store, 'after_intent_commit')
    with pytest.raises(FitReprocessError, match='reprocess_intent_exists'):
        reprocess_fit(store, 1)
    with monkeypatch.context() as patch:
        patch.setattr('coaching.coros_commands.time.time', lambda: FETCHED + 1)
        new = _private_response(
            commands.data_dir, TOOL, {}, {**PAIR, 'limit': 1}, embedded_fit(data),
        )
    store.set_state(KEY, {'status': 'available', 'provenance': new})
    with pytest.raises(FitReprocessError, match='response_not_latest'):
        reprocess_fit(store, 1, response=old['sha256'])
    assert recover_fit_intents(store).outcomes[0].reason == 'response_not_latest'
    assert reprocess_fit(store, 1, response=new['sha256']).status == 'reprocessed'
    assert rows(store, 'SELECT intent_id FROM live_fit_current') == [(2,)]
    assert rows(store, 'SELECT acquired_at FROM original_files') == [
        ('2023-11-14T22:13:21+00:00',),
    ]


def test_same_second_real_requests_invalidate_interrupted_replay(retained, monkeypatch):
    commands, _, data = retained
    store = commands.store
    store.set_state('coros:fit_quota', {'reservations': [], 'high_water': 0})
    commands.invoke = lambda _: embedded_fit(data)
    monkeypatch.setattr('coaching.coros_commands.time.time', lambda: FETCHED)
    first = commands.fit(tool=TOOL)['provenance']
    first_bytes = (commands.data_dir / first['path']).read_bytes()
    _interrupt_reprocess(monkeypatch, store, 'after_intent_commit')
    second = commands.fit(tool=TOOL)['provenance']
    assert first['observation_id'] != second['observation_id']
    assert first['path'] != second['path'] and first['sha256'] != second['sha256']
    assert (commands.data_dir / first['path']).read_bytes() == first_bytes
    a, b = (json.loads((commands.data_dir / item['path']).read_bytes())
            for item in (first, second))
    assert a.pop('observation_id') != b.pop('observation_id')
    assert a == b and a['acquired_at'] == FETCHED
    assert recover_fit_intents(store).outcomes[0].reason == 'response_not_latest'
    assert rows(store, 'SELECT state FROM coros_fit_jobs') == [('blocked',)]


@pytest.mark.parametrize('bad_json', ['duplicate', 'Infinity', '1e999'])
def test_ambiguous_or_nonfinite_envelope_rejected(retained, bad_json):
    commands, provenance, _ = retained
    payload = json.loads((commands.data_dir / provenance['path']).read_bytes())
    encoded = json.dumps(payload)
    if bad_json == 'duplicate':
        encoded = encoded.replace('"arguments": {', '"arguments": {"labelId": "wrong", ')
    else:
        encoded = encoded.replace('"schema": {}', f'"schema": {{"metadata": {bad_json}}}')
    ref = _repoint(commands, payload, encoded=encoded.encode())
    with pytest.raises(FitReprocessError, match='^invalid_response_request$'):
        reprocess_fit(commands.store, 1, response=ref)
    assert rows(commands.store, 'SELECT id FROM live_fit_intents') == []


def test_live_fit_writer_rejects_nonfinite_metadata_without_replacing_pointer(retained):
    commands, _, data = retained
    store = commands.store
    previous = store.get_state(KEY)
    store.set_state('coros:fit_quota', {'reservations': [], 'high_water': 0})
    commands.invoke = lambda _: {**embedded_fit(data), 'metadata': float('inf')}
    with pytest.raises(CorosCommandError, match='supported JSON envelope'):
        commands.fit(tool=TOOL)
    assert store.get_state(KEY) == previous


@pytest.mark.parametrize('bad_timestamp', [
    'not-a-timestamp', '2024-02-30T12:00:00.000000+00:00', '2024-01-01T24:00:00.000000+00:00',
    '2024-01-01T12:00:00.000000Z', '2024-01-01T12:00:00+00:00',
])
def test_bad_timestamp_clone_is_rejected_at_insert_and_recovery(
    retained, monkeypatch, bad_timestamp,
):
    commands, _, _ = retained
    store = commands.store
    _interrupt_reprocess(monkeypatch, store, 'after_promotion')
    with store.connection() as db:
        clone = dict(db.execute('SELECT * FROM live_fit_intents').fetchone())
        clone.pop('id')
        proof = json.loads(clone['reprocess_provenance_json'])
        proof['processed_at'] = bad_timestamp
        clone['reprocess_provenance_json'] = json.dumps(proof)
        sql = (f"INSERT INTO live_fit_intents ({','.join(clone)}) "
               f"VALUES ({','.join('?' for _ in clone)})")
        with pytest.raises(sqlite3.IntegrityError, match='invalid FIT replay provenance'):
            db.execute(sql, tuple(clone.values()))
        # Simulate a corrupted row that bypassed the insertion guard.
        db.execute('DROP TRIGGER live_fit_reprocess_validate')
        db.execute(sql, tuple(clone.values()))
    outcome = recover_fit_intents(store, cursor=1).outcomes[0]
    assert outcome.reason == 'invalid_reprocess_provenance'
    assert rows(store, 'SELECT state FROM coros_fit_jobs') == [('blocked',)]
    assert rows(store, 'SELECT * FROM live_fit_current') == []


def test_corrupt_nonnull_proof_cannot_recover_as_live_intent(retained, monkeypatch):
    commands, _, data = retained
    store = commands.store
    _interrupt_reprocess(monkeypatch, store, 'after_promotion')
    store.set_state('coros:fit_quota', {'reservations': [], 'high_water': 0})
    commands.invoke = lambda _: embedded_fit(data)
    commands.fit(tool=TOOL)  # A newer observation of the same FIT bytes.
    assert recover_fit_intents(store).outcomes[0].reason == 'response_not_latest'

    with store.connection() as db:
        clone = dict(db.execute('SELECT * FROM live_fit_intents').fetchone())
        clone.pop('id')
        clone.pop('reprocess_provenance_json')
        sql = (f"INSERT INTO live_fit_intents ({','.join(clone)},reprocess_provenance_json) "
               f"VALUES ({','.join('?' for _ in clone)},CAST(? AS TEXT))")
        with pytest.raises(sqlite3.IntegrityError, match='invalid FIT replay provenance'):
            db.execute(sql, (*clone.values(), b'\xff'))
        db.execute('DROP TRIGGER live_fit_reprocess_validate')
        for damaged in (b'\xff', b' ' * 513):
            db.execute(sql, (*clone.values(), damaged))
        present = db.execute('SELECT count(reprocess_provenance_json) FROM live_fit_intents')
        assert present.fetchone()[0] == 3

    outcomes = recover_fit_intents(store, cursor=1).outcomes
    assert [outcome.reason for outcome in outcomes] == ['invalid_reprocess_provenance'] * 2
    assert rows(store, 'SELECT * FROM live_fit_current') == []
    assert rows(store, 'SELECT * FROM live_fit_intent_completions') == []
    assert rows(store, 'SELECT state, attempts FROM coros_fit_jobs') == [('blocked', 3)]


def test_corrupt_nonnull_proof_cannot_complete_after_promotion(retained, monkeypatch):
    commands, _, data = retained
    store = commands.store

    def damage_before_completion(stage):
        if stage != 'after_promotion':
            return
        new = _private_response(
            commands.data_dir, TOOL, {}, {**PAIR, 'limit': 1}, embedded_fit(data),
        )
        store.set_state(KEY, {'status': 'available', 'provenance': new})
        with store.connection() as db:
            db.execute('DROP TRIGGER live_fit_intent_no_update')
            db.execute('UPDATE live_fit_intents SET reprocess_provenance_json=CAST(? AS TEXT)',
                       (b'\xff',))

    monkeypatch.setattr('coaching.live_fit._checkpoint', damage_before_completion)
    with pytest.raises(FitReprocessError, match='^invalid_reprocess_provenance$'):
        reprocess_fit(store, 1)
    assert rows(store, 'SELECT * FROM live_fit_current') == []
    assert rows(store, 'SELECT * FROM live_fit_intent_completions') == []
    assert rows(store, 'SELECT state, attempts FROM coros_fit_jobs') == [('blocked', 3)]


@pytest.mark.parametrize('saved', [True, False])
def test_requested_queue_replay_requires_same_admitted_observation(retained, monkeypatch, saved):
    commands, old, data = retained
    store = commands.store
    store.set_state('coros:fit_quota', {'reservations': [], 'high_water': 0})
    with store.connection() as db:
        db.execute("UPDATE coros_fit_jobs SET state='pending', due_at=0")

    def stop(*args, **kwargs):
        raise Interrupted

    commands.invoke = (lambda _: embedded_fit(data)) if saved else stop
    with monkeypatch.context() as patch:
        if saved:
            patch.setattr('coaching.coros_fit.commit_live_fit', stop)
        with pytest.raises(Interrupted):
            sync_coros(commands)
    state, attempts, admitted = rows(
        store, 'SELECT state, attempts, request_observation_id FROM coros_fit_jobs',
    )[0]
    assert (state, attempts) == ('requested', 4)
    latest = store.get_state(KEY)['provenance']
    assert rows(store, 'SELECT id FROM live_fit_intents') == []
    quota = store.get_state('coros:fit_quota')
    commands.invoke = _deny
    if saved:
        assert latest['observation_id'] == admitted
        assert reprocess_fit(store, 1).status == 'reprocessed'
        assert rows(store, 'SELECT state, attempts FROM coros_fit_jobs') == [('completed', 4)]
    else:
        assert latest == old and latest['observation_id'] != admitted
        with pytest.raises(FitReprocessError, match='ineligible_fit_job'):
            reprocess_fit(store, 1)
    assert store.get_state('coros:fit_quota') == quota


def test_reprocess_joins_outer_writer_lock_without_releasing_it(retained):
    commands, _, _ = retained
    lock_path = commands.data_dir / '.writer.lock'

    def competing_writer():
        with exclusive_lock(lock_path):
            pass

    with exclusive_lock(lock_path), ThreadPoolExecutor() as pool:
        assert reprocess_fit(commands.store, 1, migrate=True).status == 'reprocessed'
        with pytest.raises(ProcessLocked):
            pool.submit(competing_writer).result()


def test_cli_locks_before_schema_upgrade(retained, monkeypatch, capsys):
    commands, provenance, _ = retained
    payload = json.loads((commands.data_dir / provenance['path']).read_bytes())
    del payload['observation_id']
    legacy_ref = _repoint(commands, payload)
    # Restore schema 14, leaving the retained evidence intact.
    with commands.store.connection() as db:
        db.execute('DELETE FROM schema_migrations WHERE version>=15')
        db.execute('DROP TABLE auto_link_undos')
        db.execute('DROP TABLE auto_link_audit')
        db.execute('DROP TABLE auto_link_settings')
        db.execute('DROP INDEX auto_link_unlink_history')
        db.execute('DROP TRIGGER live_fit_reprocess_validate')
        db.execute('ALTER TABLE live_fit_intents DROP COLUMN reprocess_provenance_json')
        db.execute('ALTER TABLE coros_fit_jobs DROP COLUMN request_observation_id')
    with exclusive_lock(commands.data_dir / '.writer.lock'), ThreadPoolExecutor() as pool:
        result = pool.submit(cli, commands.data_dir, 'reprocess-fit', '1').result()
        assert result == 1
    assert capsys.readouterr().err == 'writer_lock_unavailable\n'
    assert rows(commands.store, 'SELECT max(version) FROM schema_migrations') == [(14,)]
    monkeypatch.setattr('coaching.coros_maintenance_cli.CorosCommands.connected', _deny)
    assert cli(commands.data_dir, 'reprocess-fit', '1') == 0
    assert rows(commands.store, 'SELECT max(version) FROM schema_migrations') == [(16,)]
    proof = json.loads(rows(commands.store, 'SELECT reprocess_provenance_json '
                                          'FROM live_fit_intents')[0][0])
    assert proof['observation_ref'] == f'legacy:{legacy_ref}'
    assert proof['fetched_at_epoch_seconds'] == FETCHED
