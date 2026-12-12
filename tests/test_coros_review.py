"""Offline integration regressions for COROS backlog failure and recovery paths."""

import hashlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from test_provider_jobs import DAY1, pairs, rows
from test_provider_jobs import queue as queue  # noqa: F401

from coaching import live_fit
from coaching.cli import main
from coaching.coros_commands import CorosCommandError
from coaching.coros_connection import (
    CorosAuthError,
    CorosConnectionError,
    CorosCooldown,
    CorosSchemaError,
)
from coaching.coros_fit import fetch_selected_fit
from coaching.coros_queue import sync_coros
from coaching.coros_quota import DAY, CorosFitQuotaExceeded, reserve_fit
from coaching.locks import ProcessLocked, exclusive_lock
from coaching.provider_jobs import provider_jobs
from coaching.sync import Scheduler


@pytest.mark.parametrize(('error', 'coverage', 'delay'), [
    (CorosAuthError('synthetic private'), 'blocked', 300),
    (CorosCooldown(seconds=1200), 'blocked', 1200),
    (CorosConnectionError('synthetic private'), 'error', 300),
])
def test_scheduler_reports_coros_failures_and_honors_retry(
    queue, monkeypatch, error, coverage, delay,
):
    commands, provider = queue
    provider['history'] = pairs('aged')
    commands.history(DAY1, DAY1)
    provider['history'] = error
    creds = commands.data_dir / 'tokens' / 'coros-mcp.json'
    creds.parent.mkdir()
    creds.touch()
    settings = SimpleNamespace(data_dir=commands.data_dir, strava_client_id=None,
                               strava_client_secret=None)

    def invoke(_directory, operation, **_kwargs):
        with pytest.raises(ProcessLocked):
            with exclusive_lock(commands.data_dir / '.writer.lock'):
                pass
        return commands.invoke(operation)

    monkeypatch.setattr('coaching.provider_jobs.invoke_coros_operation', invoke)
    clock = lambda: datetime.fromtimestamp(provider['now'], UTC)  # noqa: E731
    jobs = provider_jobs(settings, commands.store, clock=clock)
    scheduler = Scheduler(commands.store, commands.data_dir / '.writer.lock', clock=clock)
    assert scheduler.run_due(jobs) == {}
    scheduler.set_enabled('coros', True)
    outcome = scheduler.run_due(jobs, include_reports=True)['coros']
    assert outcome['outcome'] == 'failed'
    report = outcome['report']
    assert report['coverage']['state'] == coverage and report['provider_failure'] is True
    assert report['fit_acquisition']['downloaded'] == int(coverage == 'error')
    assert 'synthetic private' not in json.dumps(report)
    status = scheduler.status()['coros']
    assert status['last_outcome'] == 'failed' and status['retry_count'] == 1
    assert status['report'] == report
    assert datetime.fromisoformat(status['retry_after_at']).timestamp() == provider['now'] + delay
    provider['now'] += delay - 1
    assert scheduler.run_due(jobs, include_reports=True) == {'coros': 'not_due'}


def test_managed_cli_reports_failure_nonzero(queue, monkeypatch, capsys):
    commands, provider = queue
    provider['history'] = CorosAuthError('synthetic private')
    monkeypatch.setattr('coaching.coros_commands.CorosCommands', lambda *a, **kw: commands)
    args = ['--data-dir', str(commands.data_dir), 'coros', 'sync', '--start', str(DAY1),
            '--end', str(DAY1)]
    assert main(args) == 1
    result = capsys.readouterr()
    assert result.err == '' and 'synthetic private' not in result.out
    assert json.loads(result.out)['stop'] == 'authorization'


@pytest.mark.parametrize('response', [
    {'content': []}, {'content': [{'type': 'image', 'data': 'not-a-history-record'}]},
    {'content': [{'type': 'text', 'text': '9' * 5000}]},
    {'content': [{'type': 'text', 'text': json.dumps('LabelId: a | SportType: ' + '9' * 5000)}]},
    {'structuredContent': {'activities': pairs('\ud800')}},
    {'structuredContent': {'activities': {'opaque': True}}},
    {'content': [{'type': 'resource', 'resource': {'blob': b'bad'}}]},
    {'content': [{'type': 'text', 'text': '[]'}]},
])
def test_bad_history_does_not_commit_or_suppress_due_work(queue, response):
    commands, provider = queue
    provider['history'] = pairs('aged')
    commands.history(DAY1, DAY1)
    invoke = commands.invoke
    commands.invoke = lambda op: response if op.tool_name == 'querySportRecords' else invoke(op)
    result = sync_coros(commands, start=DAY1, end=DAY1)
    assert result['coverage']['state'] == 'blocked'
    assert result['fit_acquisition']['downloaded'] == 1
    with commands.store.connection() as db:
        assert db.execute('SELECT count(*) FROM coros_history_observations').fetchone()[0] == 1


@pytest.mark.parametrize('state', ['requested', 'blocked', 'exhausted'])
@pytest.mark.parametrize('damage', [None, 'file', 'identity'])
def test_offline_recovery_reconciles_only_verified_job(queue, monkeypatch, state, damage):
    commands, provider = queue
    provider['history'] = pairs('aged')
    commands.history(DAY1, DAY1)

    def interrupt(stage):
        if stage == 'during_completion':
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(live_fit, '_checkpoint', interrupt)
        with pytest.raises(KeyboardInterrupt):
            sync_coros(commands)
    assert rows(commands)[0][:3] == ('aged', 'requested', 1)
    with commands.store.connection() as db:
        assert db.execute('SELECT count(*) FROM live_fit_source_file_relations').fetchone()[0] == 0
        db.execute('UPDATE coros_fit_jobs SET state=?', (state,))
    if damage == 'file':
        next((commands.data_dir / 'raw').glob('*.fit')).write_bytes(b'tampered')
    elif damage == 'identity':
        commands.store.upsert_source('coros', 'aged', dict(labelId='aged', sportType=200),
                                     sport='200')
    outcome = live_fit.recover_fit_intents(commands.store).outcomes[0]
    assert outcome.status == ('unresolved' if damage else 'recovered')
    assert rows(commands)[0][:3] == ('aged', state if damage else 'completed', 1)
    assert provider['calls'] == ['history', 'aged']


@pytest.mark.parametrize('replace', [False, True])
def test_raw_verified_shortcut_rechecks_pinned_original(queue, monkeypatch, replace):
    commands, provider = queue
    provider['history'] = pairs('aged')
    sync_coros(commands, start=DAY1, end=DAY1)
    commands.select('aged', 100)
    with commands.store.connection() as db:
        db.execute("UPDATE coros_fit_jobs SET state='blocked'")
    if replace:
        def swap(stage):
            if stage == 'during_verified_reconciliation':
                path = next((commands.data_dir / 'raw').glob('*.fit'))
                path.rename(path.with_suffix('.backup'))
                path.write_bytes(b'tampered')

        monkeypatch.setattr(live_fit, '_checkpoint', swap)
        with pytest.raises(live_fit.LiveFitError):
            commands.fit()
    else:
        assert commands.fit()['status'] == 'already_downloaded'
    assert rows(commands)[0][1] == ('blocked' if replace else 'completed')
    assert provider['calls'] == ['history', 'aged']


@pytest.mark.parametrize('failure', [CorosAuthError('synthetic'), CorosCooldown(seconds=60)])
def test_raw_url_manual_and_queue_share_rolling_boundary(queue, failure):
    commands, provider = queue
    provider['history'] = pairs('queued', 'manual', 'raw')
    commands.history(DAY1, DAY1)
    store = commands.store
    for stamp in (1000, *([1001] * 46)):
        reserve_fit(store, stamp)
    provider['now'] = 1001
    commands.select('raw', 100)
    assert commands.fit()['status'] == 'available'  # Raw URL tool, no URL retrieval.
    commands.select('manual', 100)
    assert fetch_selected_fit(commands)['status'] == 'downloaded'

    def fail():
        raise failure

    provider['fit'] = fail
    expected = 'authorization' if isinstance(failure, CorosAuthError) else 'provider_cooldown'
    assert sync_coros(commands)['stop'] == expected
    assert len(store.get_state('coros:fit_quota')['reservations']) == 50
    assert rows(commands)[0][:3] == ('queued', 'requested', 1)
    provider['now'] = 1000 + DAY - 1
    with pytest.raises(CorosFitQuotaExceeded):
        commands.select('raw', 100)
        commands.fit()
    provider['now'] += 1
    provider['fit'] = lambda: {'structuredContent': {'files': []}}
    assert commands.fit()['status'] == 'available'
    assert sync_coros(commands)['stop'] == 'fit_quota'
    assert rows(commands)[0][:3] == ('queued', 'requested', 1)


@pytest.mark.parametrize('count', [0, 3, 50])
def test_legacy_quota_release_boundaries(queue, count):
    commands, _ = queue
    store = commands.store
    store.set_state('coros:fit_quota', {'started_at': 1000, 'attempts': count})
    with pytest.raises(CorosFitQuotaExceeded) as denied:
        reserve_fit(store, 1000 + DAY - 1)
    assert denied.value.retry_at == 1000 + DAY
    if count == 50:
        with pytest.raises(CorosFitQuotaExceeded) as denied:
            reserve_fit(store, 1000 + DAY)
        assert denied.value.retry_at == 1000 + 2 * DAY
    else:
        assert reserve_fit(store, 1000 + DAY) == count + 1
    assert reserve_fit(store, 1000 + 2 * DAY) == 1


@pytest.mark.parametrize('forbidden', [False, True])
def test_real_mcp_inventory_and_metadata_failures(queue, monkeypatch, forbidden):
    import httpx

    from coaching.coros_connection import (
        DEFAULT_ENDPOINT,
        McpSdkProtocol,
        OAuthMetadata,
        PrivateConnectionStore,
        invoke_coros_operation,
    )

    commands, provider = queue
    provider['history'] = pairs('aged')
    commands.history(DAY1, DAY1)
    before = rows(commands)
    issuer = 'https://auth.coros.com'
    protected = 'https://mcp.coros.com/.well-known/oauth-protected-resource/mcp'
    metadata = OAuthMetadata(DEFAULT_ENDPOINT, issuer, issuer + '/authorize', issuer + '/token',
                             None, ('mcp',))
    requests = []

    def respond(request):
        url = str(request.url)
        if request.method == 'GET':
            requests.append(('GET', url))
            if url == DEFAULT_ENDPOINT:
                if forbidden:
                    return httpx.Response(403)
                return httpx.Response(401, headers={
                    'WWW-Authenticate': f'Bearer resource_metadata="{protected}"',
                })
            if url == protected:
                return httpx.Response(200, json={
                    'resource': DEFAULT_ENDPOINT, 'authorization_servers': [issuer],
                })
            assert url == issuer + '/.well-known/oauth-authorization-server'
            return httpx.Response(200, json={
                'issuer': issuer, 'authorization_endpoint': metadata.authorization_endpoint,
                'token_endpoint': metadata.token_endpoint, 'scopes_supported': ['mcp'],
            })
        assert request.method == 'POST' and url == DEFAULT_ENDPOINT
        payload = json.loads(request.content)
        method = payload['method']
        requests.append(('POST', method))
        if method == 'initialize':
            result = {'protocolVersion': payload['params']['protocolVersion'], 'capabilities': {},
                      'serverInfo': {'name': 'synthetic', 'version': '1'}}
        elif method == 'notifications/initialized':
            return httpx.Response(202)
        else:
            assert method == 'tools/list'
            result = {'tools': [{'name': 'downloadActivityFitFiles',
                                 'inputSchema': 'not-an-object'}]}
        return httpx.Response(200, json={'jsonrpc': '2.0', 'id': payload['id'], 'result': result})

    def client(**kwargs):
        return httpx.AsyncClient(transport=httpx.MockTransport(respond), **kwargs)

    protocol = McpSdkProtocol(timeout_seconds=2)
    protocol.httpx = SimpleNamespace(AsyncClient=client)
    PrivateConnectionStore(commands.data_dir, metadata, protocol)._save({
        'token': {'access_token': 'synthetic-access', 'token_type': 'Bearer'},
    })
    monkeypatch.setattr('coaching.coros_connection.McpSdkProtocol', lambda **kwargs: protocol)
    commands.invoke = lambda op: invoke_coros_operation(commands.data_dir, op, timeout_seconds=2)
    if forbidden:
        report = sync_coros(commands, start=DAY1, end=DAY1)
        assert report['provider_failure'] and report['stop'] == 'authorization'
        assert report['coverage']['state'] == 'blocked'
        assert report['fit_acquisition']['attempted'] == 0
        assert rows(commands) == before
        assert commands.store.get_state('coros:fit_quota') is None
        assert requests == [('GET', DEFAULT_ENDPOINT)]
    else:
        report = sync_coros(commands)
        assert report['fit_acquisition']['blocked'] == 1, (report, requests)
        assert report['fit_acquisition']['retry'] == 0
        assert rows(commands)[0][:3] == ('aged', 'blocked', 1)
        assert commands.store.get_state('coros:fit_quota')['reservations'] == [provider['now']]
        assert requests == [
            ('GET', DEFAULT_ENDPOINT), ('GET', protected),
            ('GET', issuer + '/.well-known/oauth-authorization-server'),
            ('POST', 'initialize'), ('POST', 'notifications/initialized'), ('POST', 'tools/list'),
        ]
        provider['now'] += DAY
        assert sync_coros(commands)['fit_acquisition']['attempted'] == 0


def test_fit_schema_block_never_retries(queue):
    commands, provider = queue
    provider['history'] = pairs('aged')
    commands.history(DAY1, DAY1)

    def fail():
        raise CorosSchemaError('synthetic private')

    provider['fit'] = fail
    report = sync_coros(commands)
    assert report['fit_acquisition']['attempted'] == report['fit_acquisition']['blocked'] == 1
    assert rows(commands)[0][:3] == ('aged', 'blocked', 1)
    provider['now'] += DAY
    assert sync_coros(commands)['fit_acquisition']['attempted'] == 0
    assert provider['calls'] == ['history', 'aged']


def test_managed_caps_and_writer_lock(queue, monkeypatch):
    commands, provider = queue
    provider['history'] = pairs(*(f'a{i}' for i in range(11)))
    commands.history(DAY1, DAY1)
    with pytest.raises(CorosCommandError):
        sync_coros(commands, max_attempts=11)
    with exclusive_lock(commands.data_dir / '.writer.lock'), pytest.raises(ProcessLocked):
        sync_coros(commands, max_attempts=10)
    with monkeypatch.context() as patch:
        clock = iter((0, 180)).__next__
        patch.setattr('coaching.coros_queue.time', SimpleNamespace(monotonic=clock))
        assert sync_coros(commands, max_attempts=10)['stop'] == 'budget'
    assert provider['calls'] == ['history']
    assert sync_coros(commands, max_attempts=10)['fit_acquisition']['downloaded'] == 10
    assert rows(commands)[-1][1] == 'pending'


def test_history_envelope_hash_mode_parent_sync_and_size(queue, monkeypatch):
    commands, provider = queue
    import os

    real_fsync = os.fsync
    synced = []

    def record(fd):
        synced.append(os.fstat(fd).st_ino)
        real_fsync(fd)

    monkeypatch.setattr('coaching.coros_commands.os.fsync', record)
    commands.history(DAY1, DAY1)
    with commands.store.connection() as db:
        digest, relative = db.execute(
            'SELECT response_sha256,response_path FROM coros_history_observations'
        ).fetchone()
    path = commands.data_dir / relative
    assert path.stat().st_mode & 0o777 == 0o600
    assert hashlib.sha256(path.read_bytes()).hexdigest() == digest
    assert synced == [p.stat().st_ino for p in (path, path.parent, path.parent.parent,
                                                commands.data_dir)]
    provider['history'] = [{'labelId': 'oversize', 'sportType': 100, 'title': 'x' * 2_000_000}]
    with pytest.raises(CorosCommandError, match='byte limit'):
        commands.history(DAY1, DAY1)
    assert not rows(commands)
    assert list(path.parent.iterdir()) == [path]
