import json
import sqlite3
import struct
from datetime import date

import pytest
from test_coros_fit_delivery import PAIR, embedded_fit
from test_coros_fit_delivery import live as delivery_fixture
from test_fit_recovery import Interrupted, counts, interrupt
from test_legacy_fit_verification import _seed_v1
from test_storage_safety import _fit_crc

from coaching.cli import main
from coaching.coros_fit import fetch_selected_fit
from coaching.coros_maintenance import reconcile_history, refresh_fit
from coaching.coros_queue import sync_coros
from coaching.coros_quota import reserve_fit
from coaching.fit_orphans import inventory_fit_orphans
from coaching.live_fit import LiveFitError
from coaching.locks import exclusive_lock
from coaching.match_heads import head
from coaching.match_service import _input
from coaching.match_work_schema import generation


@pytest.fixture
def completed(tmp_path):
    commands, calls, data = delivery_fixture.__wrapped__(tmp_path)
    commands.invoke = lambda op: {'activities': [PAIR]}
    commands.history(date(2024, 1, 1), date(2024, 1, 1))
    commands.invoke = lambda op: (calls.append(op), embedded_fit(data))[1]
    assert sync_coros(commands)['fit_acquisition']['downloaded'] == 1
    return commands, calls, data


def rows(store, sql):
    with store.connection() as db:
        return [tuple(row) for row in db.execute(sql)]


def changed_fit(data, protocol=0x11):
    header = data[:1] + bytes([protocol]) + data[2:12]
    return header + struct.pack('<H', _fit_crc(header)) + b'\x00\x00'


def current(store):
    with store.connection() as db:
        return head(db, 1, 'coros', schema12=True), generation(db)


def test_refresh_keeps_job_and_previous_versions(completed):
    commands, calls, data = completed
    store = commands.store
    original = rows(store, 'SELECT * FROM live_fit_acquisitions')
    job = rows(store, 'SELECT * FROM coros_fit_jobs')
    assert refresh_fit(commands, [1])['refreshes'][0]['state'] == 'completed'
    assert counts(store) == (2, 1, 1, 1, 2)
    assert rows(store, 'SELECT * FROM live_fit_acquisitions') == original
    changed = changed_fit(data)
    commands.invoke = lambda op: (calls.append(op), embedded_fit(changed))[1]
    assert refresh_fit(commands, [1])['refreshes'][0]['state'] == 'completed'
    assert counts(store) == (3, 2, 2, 2, 3)
    assert rows(store, 'SELECT * FROM live_fit_acquisitions ORDER BY id')[:1] == original
    commands.invoke = lambda op: (calls.append(op), embedded_fit(b'invalid'))[1]
    assert refresh_fit(commands, [1])['refreshes'][0]['state'] == 'failed'
    assert counts(store) == (3, 2, 2, 2, 3)
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == job
    assert fetch_selected_fit(commands)['status'] == 'already_downloaded'
    assert len(calls) == 4


def test_reversion_changes_matching_head_only_on_content_change(completed, monkeypatch):
    from coaching.evidence_service import _save

    commands, _, data = completed
    store = commands.store
    monkeypatch.setattr('coaching.coros_maintenance.after_acquisition', lambda store: None)
    assert current(store)[0] == (1, None)
    before = current(store)[1]
    refresh_fit(commands, [1])
    assert current(store) == ((1, None), before)
    assert rows(store, 'SELECT intent_id FROM live_fit_current') == [(2,)]
    commands.invoke = lambda op: embedded_fit(changed_fit(data))
    refresh_fit(commands, [1])
    assert current(store) == ((2, None), before + 1)
    commands.invoke = lambda op: embedded_fit(data)
    refresh_fit(commands, [1])
    assert current(store) == ((1, None), before + 2)
    assert rows(store, 'SELECT state,input_id FROM match_work') == [('pending', None)]
    with store.connection() as db:
        # The newer acquisition's cached evidence must not mask selection of A.
        for ref in (1, 2):
            _save(db, 1, 'coros_fit_acquisition_id', ref, 'fixture', {
                'matching': {}, 'kind': 'synthetic', 'fingerprint': '0' * 64, 'limitations': [],
            }, {})
        chosen = db.execute('SELECT id FROM normalized_evidence_versions '
                            'WHERE coros_fit_acquisition_id=1').fetchone()[0]
        monkeypatch.setattr('coaching.match_service._detail', lambda row, provider: row['id'])
        assert _input(db, 1, 'coros') == chosen
    before_failure = current(store)
    commands.invoke = lambda op: embedded_fit(b'invalid')
    assert refresh_fit(commands, [1])['refreshes'][0]['state'] == 'failed'
    assert current(store) == before_failure


def test_refresh_respects_rolling_quota(completed):
    commands, calls, _ = completed
    for _ in range(49):
        reserve_fit(commands.store, commands.clock())
    before = current(commands.store)
    assert refresh_fit(commands, [1])['refreshes'][0]['reason'] == 'fit_quota'
    assert current(commands.store) == before
    assert fetch_selected_fit(commands)['status'] == 'already_downloaded'
    assert len(calls) == 1


def cli(tmp_path, *args):
    return main(['--data-dir', str(tmp_path), 'coros', *args])


def test_reset_atomic_offline_and_reconcile_leaves_attempts(completed, monkeypatch, capsys):
    commands, _, _ = completed
    store = commands.store
    monkeypatch.setenv('COACHING_SECRETS_PATH', str(commands.data_dir / 'raw'))
    with store.connection() as db:
        db.execute("UPDATE coros_fit_jobs SET state='exhausted', attempts=5")
    before = rows(store, 'SELECT * FROM coros_fit_jobs')
    commands.invoke = lambda op: {'activities': [PAIR]}
    window = dict(start=date(2024, 1, 1), end=date(2024, 1, 1))
    assert reconcile_history(commands, **window)['coverage']['state'] == 'unknown'
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == before
    assert cli(commands.data_dir, 'reset', '1', '2') == 1
    assert cli(commands.data_dir, 'reset', '1', '1') == 2
    with pytest.raises(SystemExit):
        cli(commands.data_dir, 'reset', 'private-test-argument')
    assert 'private-test-argument' not in capsys.readouterr().err
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == before
    assert cli(commands.data_dir, 'reset', '1') == 0
    assert json.loads(capsys.readouterr().out) == {'reset': [1]}
    assert rows(store, 'SELECT state,attempts FROM coros_fit_jobs') == [('pending', 0)]


def test_recovery_cli_real_intent_locked_migration(tmp_path, monkeypatch, capsys):
    with monkeypatch.context() as schema:
        schema.setattr('coaching.storage.SCHEMA_VERSION', 12)
        commands, calls, _ = delivery_fixture.__wrapped__(tmp_path)
    interrupt(monkeypatch, commands, 'after_promotion')
    monkeypatch.setenv('COACHING_SECRETS_PATH', str(tmp_path / 'raw'))
    assert cli(tmp_path, 'recover-fit', '--limit', '21') == 2
    with exclusive_lock(tmp_path / '.writer.lock'):
        assert cli(tmp_path, 'recover-fit') == 1
        assert rows(commands.store, 'SELECT max(version) FROM schema_migrations') == [(12,)]
    assert 'writer_lock_unavailable' in capsys.readouterr().err
    assert cli(tmp_path, 'recover-fit') == 0
    assert json.loads(capsys.readouterr().out) == {
        'next_cursor': None, 'outcomes': [{'intent_id': 1, 'reason': None, 'status': 'recovered'}],
    }
    assert counts(commands.store) == (1, 1, 1, 1, 1)
    assert rows(commands.store, 'SELECT max(version) FROM schema_migrations') == [(13,)]
    assert len(calls) == 1


def test_refresh_intent_recovery_does_not_change_normal_job(completed, monkeypatch, capsys):
    commands, calls, _ = completed
    store = commands.store
    job = rows(store, 'SELECT * FROM coros_fit_jobs')

    def crash(stage):
        if stage == 'after_promotion':
            raise Interrupted

    with monkeypatch.context() as patch:
        patch.setattr('coaching.live_fit._checkpoint', crash)
        with pytest.raises(Interrupted):
            refresh_fit(commands, [1])
    assert cli(commands.data_dir, 'refresh-status', '1') == 0
    assert json.loads(capsys.readouterr().out)['refreshes'][0]['state'] == 'requested'
    assert cli(commands.data_dir, 'recover-fit', '--cursor', '1') == 0
    assert json.loads(capsys.readouterr().out)['outcomes'][0]['status'] == 'recovered'
    assert rows(store, 'SELECT state FROM coros_fit_refreshes') == [('completed',)]
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == job
    assert counts(store) == (2, 1, 1, 1, 2) and len(calls) == 2


def test_older_refresh_recovery_retains_newer_selection(completed, monkeypatch, capsys):
    commands, _, data = completed
    store = commands.store
    commands.invoke = lambda op: embedded_fit(changed_fit(data))

    def crash(stage):
        if stage == 'after_promotion':
            raise Interrupted

    with monkeypatch.context() as patch:
        patch.setattr('coaching.live_fit._checkpoint', crash)
        with pytest.raises(Interrupted):
            refresh_fit(commands, [1])
    commands.invoke = lambda op: embedded_fit(data)
    refresh_fit(commands, [1])
    before = current(store)
    assert rows(store, 'SELECT intent_id FROM live_fit_current') == [(3,)]
    for statement in (
        'UPDATE coros_fit_refreshes SET intent_id=NULL WHERE id=1',
        'UPDATE coros_fit_refreshes SET intent_id=3 WHERE id=1',
        'UPDATE coros_fit_refreshes SET source_id=2 WHERE id=1',
        'DELETE FROM coros_fit_refreshes WHERE id=1',
        'UPDATE live_fit_intents SET refresh_id=NULL WHERE id=2',
    ):
        with pytest.raises(sqlite3.IntegrityError), store.connection() as db:
            db.execute(statement)
    # Simulate damaged storage after bypassing the schema guard. Recovery must
    # identify the intent as a refresh anyway and not touch the ordinary job.
    with store.connection() as db:
        db.execute('DROP TRIGGER coros_fit_refresh_no_rebind')
        db.execute('UPDATE coros_fit_refreshes SET intent_id=NULL WHERE id=1')
    job = rows(store, 'SELECT * FROM coros_fit_jobs')
    assert cli(commands.data_dir, 'recover-fit', '--cursor', '1', '--limit', '1') == 0
    assert json.loads(capsys.readouterr().out)['outcomes'][0]['reason'] == 'invalid_refresh_binding'
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == job
    assert current(store) == before
    with store.connection() as db:
        db.execute('UPDATE coros_fit_refreshes SET intent_id=2 WHERE id=1')
    assert cli(commands.data_dir, 'recover-fit', '--cursor', '1', '--limit', '1') == 0
    assert json.loads(capsys.readouterr().out)['outcomes'][0]['status'] == 'recovered'
    assert rows(store, 'SELECT intent_id FROM live_fit_current') == [(3,)]
    assert rows(store, 'SELECT * FROM coros_fit_jobs') == job
    assert current(store) == before
    assert counts(store) == (3, 2, 2, 2, 3)


def test_legacy_cli_is_explicit(tmp_path, monkeypatch, capsys):
    store, _ = _seed_v1(tmp_path, monkeypatch)
    assert cli(tmp_path, 'recover-fit') == 0
    assert rows(store, 'SELECT * FROM fit_acquisitions') == []
    capsys.readouterr()
    assert cli(tmp_path, 'verify-legacy-fit') == 0
    output = json.loads(capsys.readouterr().out)
    assert output['outcomes'][0]['status'] == 'verified'
    assert set(output['outcomes'][0]) == {'state_id', 'status', 'reason'}


def test_orphan_inventory_read_only_unsafe_entries_and_rename(completed, monkeypatch):
    commands, _, data = completed
    store = commands.store
    raw = commands.data_dir / 'raw'
    for letter in 'ab':
        path = raw / (letter * 64 + '.fit')
        path.touch(mode=0o600)
        path.write_bytes(data)
    (raw / ('c' * 64 + '.fit')).symlink_to(path)
    (raw / ('d' * 64 + '.fit')).mkdir(mode=0o700)
    public = raw / ('e' * 64 + '.fit')
    public.write_bytes(data)
    public.chmod(0o644)
    monkeypatch.setattr('coaching.fit_orphans.PAGE_ENTRIES', 2)
    before = counts(store)
    cursor, seen = None, []
    while True:
        page = inventory_fit_orphans(store, cursor=cursor, limit=1)
        assert page['scanned_entries'] <= 2
        seen.extend(page['outcomes'])
        cursor = page['next_cursor']
        if cursor is None:
            break
    assert len(seen) == 2 and len({entry['entry_id'] for entry in seen}) == 2
    assert all(entry['reason'] == 'no_retained_intent_reference' for entry in seen)
    assert counts(store) == before
    cursor = inventory_fit_orphans(store, limit=1)['next_cursor']
    assert cursor is not None
    path.rename(raw / ('f' * 64 + '.fit'))
    with pytest.raises(LiveFitError, match='inventory changed'):
        inventory_fit_orphans(store, cursor=cursor)
    raw.rename(raw.with_name('moved'))
    raw.symlink_to(raw.with_name('moved'), target_is_directory=True)
    with pytest.raises(LiveFitError, match='directory is unsafe'):
        inventory_fit_orphans(store)
