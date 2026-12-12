"""Durable COROS acquisition against synthetic providers only."""

import json
import sqlite3
from datetime import date

import pytest
from test_coros_commands import TOOLS
from test_coros_fit_delivery import embedded_fit
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommands
from coaching.coros_connection import CorosAuthError, CorosConnectionError, CorosCooldown
from coaching.coros_queue import sync_coros
from coaching.coros_quota import DAY, CorosFitQuotaExceeded, reserve_fit
from coaching.storage import Store

DAY1 = date(2025, 1, 1)
DAY2 = date(2025, 2, 1)


def pairs(*labels):
    return [dict(labelId=label, sportType=100) for label in labels]


@pytest.fixture
def queue(tmp_path):
    (tmp_path / 'raw').mkdir(mode=0o700)
    (tmp_path / 'raw/coros-mcp-tools.json').write_text(json.dumps({'tools': TOOLS}))
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    provider = dict(history=[], fit=lambda: embedded_fit(minimal_fit()), now=1000, calls=[])

    def invoke(operation):
        args = operation.arguments
        provider['calls'].append(args.get('labelId', 'history'))
        if operation.tool_name == 'querySportRecords':
            if isinstance(provider['history'], Exception):
                raise provider['history']
            return {'structuredContent': {'activities': provider['history']}}
        return provider['fit']()

    return CorosCommands(tmp_path, store, invoke, clock=lambda: provider['now']), provider


def rows(commands):
    with commands.store.connection() as db:
        return [tuple(r) for r in db.execute(
            'SELECT label_id,state,attempts,due_at FROM coros_fit_jobs ORDER BY source_id'
        )]


@pytest.mark.parametrize(
    'history', [[], CorosConnectionError('private'), pairs(*map(str, range(20)))],
)
def test_aged_jobs_after_restart_and_default_five(queue, history):
    commands, provider = queue
    labels = ('z', 'y', 'x', 'w', 'v', 'u')
    provider['history'] = pairs(*labels)
    assert commands.history(DAY1, DAY1) == pairs(*labels)
    commands.store = Store(commands.store.path)
    provider.update(now=1000 + 31 * DAY, history=history)
    result = sync_coros(commands, start=DAY2, end=DAY2)
    expected = 'possibly_truncated' if history else 'unknown'
    if isinstance(history, Exception):
        expected = 'error'
    assert result['coverage']['state'] == expected
    assert provider['calls'] == ['history', 'history', *labels[:5]]
    assert result['fit_acquisition']['downloaded'] == 5
    assert 'private' not in json.dumps(result)
    sync_coros(commands, start=DAY2, end=DAY2)
    assert provider['calls'][8] == labels[-1]


def test_history_atomic_rollback_then_unsupported_and_conflict(queue):
    commands, provider = queue
    provider['history'] = pairs('a', 'b')
    with commands.store.connection() as db:
        db.execute("""CREATE TRIGGER synthetic_failure BEFORE INSERT ON coros_fit_jobs
                    WHEN NEW.label_id='b' BEGIN SELECT RAISE(ABORT,'synthetic'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        commands.history(DAY1, DAY1)
    with commands.store.connection() as db:
        for table in ('source_records', 'coros_history_observations', 'coros_fit_jobs'):
            assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0
        db.execute('DROP TRIGGER synthetic_failure')
    commands.history(DAY1, DAY1)
    provider['history'] = [dict(labelId='a', sportType=200), dict(labelId='other', sportType=999)]
    _, coverage = commands.discover(DAY1, DAY1)
    assert coverage['conflicts'] == coverage['unsupported'] == 1
    assert [(r[0], r[1]) for r in rows(commands)] == [('a', 'blocked'), ('b', 'pending')]


def test_interruption_retry_then_exhaustion(queue):
    commands, provider = queue
    provider['history'] = pairs('a')
    commands.history(DAY1, DAY1)

    def crash():
        raise KeyboardInterrupt

    provider['fit'] = crash
    with pytest.raises(KeyboardInterrupt):
        sync_coros(commands)
    assert rows(commands) == [('a', 'requested', 1, 1300)]
    assert sync_coros(commands)['fit_acquisition']['attempted'] == 0

    def fail():
        raise CorosConnectionError('private provider failure')

    provider['fit'] = fail
    for _ in range(4):
        provider['now'] = rows(commands)[0][-1]
        assert sync_coros(commands)['fit_acquisition']['attempted'] == 1
    assert rows(commands)[0][:3] == ('a', 'exhausted', 5)


def test_quota_exact_rolling_boundary_backward_and_legacy(queue):
    commands, provider = queue
    provider['history'] = pairs('a', 'b')
    commands.history(DAY1, DAY1)
    store = commands.store
    reserve_fit(store, 1000)
    for _ in range(49):
        reserve_fit(store, 2000)
    before = rows(commands)
    provider['now'] = 1000 + DAY - 1
    result = sync_coros(commands)
    assert result['stop'] == 'fit_quota' and result['cooldown_until'] == 1000 + DAY
    assert rows(commands) == before
    provider['now'] += 1
    assert sync_coros(commands)['fit_acquisition']['downloaded'] == 1
    assert rows(commands)[1] == before[1]
    with pytest.raises(CorosFitQuotaExceeded):
        reserve_fit(store, 1000)
    store.set_state('coros:fit_quota', {'started_at': 1000, 'attempts': 50})
    with pytest.raises(CorosFitQuotaExceeded) as err:
        reserve_fit(store, 1000 + DAY + 1)
    assert err.value.retry_at == 1000 + 2 * DAY


@pytest.mark.parametrize('error,stop', [(CorosAuthError('private'), 'authorization'),
                                       (CorosCooldown(seconds=120), 'provider_cooldown')])
def test_discovery_provider_stop_does_not_drain(queue, error, stop):
    commands, provider = queue
    provider['history'] = pairs('a')
    commands.history(DAY1, DAY1)
    provider['history'] = error
    report = sync_coros(commands, start=DAY2, end=DAY2)
    assert report['stop'] == stop and provider['calls'] == ['history', 'history']
    assert rows(commands)[0][:3] == ('a', 'pending', 0)
    if stop == 'provider_cooldown':
        assert sync_coros(commands)['stop'] == stop
        assert provider['calls'] == ['history', 'history']


def test_schema8_migrates_only_matching_legacy_attempts(tmp_path, monkeypatch):
    store = Store(tmp_path / 'coaching.sqlite3')
    with monkeypatch.context() as legacy:
        legacy.setattr('coaching.storage.SCHEMA_VERSION', 7)
        store.migrate()
    for pair in pairs('a', 'b', 'c'):
        store.upsert_source('coros', pair['labelId'], pair, sport='100')
    store.upsert_source('coros', 'c', {'labelId': 'c', 'sportType': 200}, sport='200')
    store.set_state(
        'coros:scheduled_fit:a:100', dict(attempts=3, status='requested', retry_after=2000),
    )
    store.set_state('coros:scheduled_fit:b:100', dict(attempts=5, status='downloaded'))
    store.set_state('coros:scheduled_fit:c:100', dict(attempts=2, status='retry', retry_after=2000))
    store.set_state('coros:scheduled_fit:d:100', dict(attempts=2, status='retry', retry_after=2000))
    store.migrate()
    store.migrate()
    jobs = rows(CorosCommands(tmp_path, store, None))
    assert jobs[0] == ('a', 'requested', 3, 2000)
    assert jobs[1][:3] == ('b', 'retry', 5)
    assert len(jobs) == 2


def test_cli_raw_history_and_managed_redaction(queue, monkeypatch, capsys):
    from coaching.cli import main

    commands, provider = queue
    monkeypatch.setattr(
        'coaching.coros_commands.CorosCommands.connected', lambda *a, **kw: commands,
    )
    provider['history'] = [{**pairs('synthetic-label')[0], 'title': 'synthetic-private-title'}]
    prefix = ['--data-dir', str(commands.data_dir)]
    dates = ['--start', str(DAY1), '--end', str(DAY1)]
    for command in (['coros', 'activities'], ['coros-activities']):
        assert main([*prefix, *command, *dates]) == 0
        assert json.loads(capsys.readouterr().out) == pairs('synthetic-label')
    assert provider['calls'] == ['history', 'history']
    assert main([*prefix, 'coros', 'sync', *dates]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out)['fit_acquisition']['downloaded'] == 1
    assert 'synthetic-' not in output.out and 'raw/' not in output.out
    assert output.err == ''
    assert main([*prefix, 'coros', 'drain']) == 0
    assert json.loads(capsys.readouterr().out)['coverage']['state'] == 'not_requested'
    assert provider['calls'] == ['history', 'history', 'history', 'synthetic-label']


def test_unsupported_delivery_is_blocked_not_unavailable(queue):
    commands, provider = queue
    provider.update(history=pairs('a'), fit=lambda: {'content': []})
    report = sync_coros(commands, start=DAY1, end=DAY1)
    assert report['backlog'] == {'blocked': 1}
    assert rows(commands)[0][:3] == ('a', 'blocked', 1)
