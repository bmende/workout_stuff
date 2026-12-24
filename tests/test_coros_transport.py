"""Exercise COROS transport budgeting and queue behavior with synthetic transport."""

import gzip
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest
from _coros_transport_support import MockCoros, Stream
from test_download_security import public_resolver
from test_provider_jobs import DAY1, pairs, rows
from test_provider_jobs import queue as queue_fixture

from coaching.coros_commands import CorosCommands
from coaching.coros_connection import DEFAULT_ENDPOINT
from coaching.coros_queue import sync_coros
from coaching.coros_transport import CorosBudgetStop, CorosTransportBudget
from coaching.downloads import download_fit

queue = queue_fixture


def test_final_fit_response_is_retained_and_next_job_unattempted(queue):
    commands, now = queue
    mock = MockCoros(commands, max_requests=17, refresh=True)
    output = mock.run()
    prefix = [('GET', DEFAULT_ENDPOINT), ('GET', mock.prm), ('GET', mock.asm)]
    tail = ['initialize', 'notifications/initialized', 'tools/list', 'tools/list:2']
    assert mock.log == [*prefix, ('POST', mock.token), *tail, 'querySportRecords',
                        *prefix, *tail, 'downloadActivityFitFiles']
    assert output['stop'] == 'budget' and output['budget_reason'] == 'requests'
    assert output['summaries'] == 5 and output['fit_acquisition']['downloaded'] == 1
    assert output['fit_acquisition']['attempted'] == 1 and not output['provider_failure']
    assert [r[2] for r in rows(commands)] == [1, 0, 0, 0, 0]
    assert commands.store.get_state('coros:fit_quota')['reservations'] == [now['now']]


def test_budget_in_sdk_setup_has_no_fit_attempt(queue):
    commands, _ = queue
    mock = MockCoros(commands, max_requests=12)
    result = mock.run()
    assert mock.log[-1] == 'initialize' and len(mock.log) == 12
    assert result['stop'] == 'budget' and not result['provider_failure']
    assert result['fit_acquisition']['attempted'] == 0
    assert commands.store.get_state('coros:fit_quota') is None


def test_default_five_with_sdk_overhead(queue):
    commands, _ = queue
    mock = MockCoros(commands, refresh=True, session=True)
    out = mock.run()
    assert out['fit_acquisition']['downloaded'] == 5
    assert not out['provider_failure']
    assert 49 <= mock.budget.requests == len(mock.log) < 120


@pytest.mark.parametrize('where', ['initial', 'tool'])
def test_429_persists_across_command_instances(queue, where):
    commands, now = queue
    mock = MockCoros(commands)
    key = ('GET', DEFAULT_ENDPOINT) if where == 'initial' else 'querySportRecords'
    mock.special[key] = lambda _: httpx.Response(429, headers={'Retry-After': '1200'})
    report = mock.run()
    assert report['provider_failure'] and report['stop'] == 'provider_cooldown'
    assert report['cooldown_until'] == now['now'] + 1200
    mock.log.clear()
    mock.special.clear()
    new_run = CorosCommands.connected(commands.data_dir, commands.store, transport=mock.transport,
                                      clock=commands.clock)
    assert sync_coros(new_run, start=DAY1, end=DAY1)['cooldown_until'] == report['cooldown_until']
    assert mock.log == []


@pytest.mark.parametrize('mode', ['gzip', 'raw', 'short', 'read'])
def test_sse_body_failure_closes_stream(queue, mode):
    commands, _ = queue
    mock = MockCoros(commands, response_bytes=4000)
    headers = {'Content-Type': 'text/event-stream'}
    if mode == 'gzip':
        headers['Content-Encoding'] = 'gzip'
        stream = Stream(gzip.compress(b'x' * 100_000))
    elif mode == 'raw':
        stream = Stream(b'x' * 2100, b'x' * 2100)
    elif mode == 'short':
        headers['Content-Length'] = '50'
        stream = Stream(b': comment\n\n')
    else:
        stream = Stream(httpx.ReadError('synthetic-private'))
    mock.special['querySportRecords'] = lambda _: httpx.Response(
        200, headers=headers, stream=stream,
    )
    report = mock.run()
    assert stream.closed and report['summaries'] == 0
    assert report['provider_failure'] == (mode in ('short', 'read'))
    if mode in ('gzip', 'raw'):
        assert report['stop'] == 'budget' and report['budget_reason'] == 'response_bytes'
    assert 'synthetic-private' not in json.dumps(report)


def test_sse_retry_uses_final_request(queue):
    commands, _ = queue
    mock = MockCoros(commands, max_requests=9)
    mock.labels = []
    stream = Stream(b'id: synthetic\nretry: 1\nevent: message\ndata: {}\n\n')
    headers = {'Content-Type': 'text/event-stream'}

    def start(message):
        final = {'jsonrpc': '2.0', 'id': message['id'], 'result': {
            'content': [], 'structuredContent': {'activities': pairs('retry-result')},
        }}
        event = b'event: message\ndata: ' + json.dumps(final).encode() + b'\n\n'
        mock.special[('GET', DEFAULT_ENDPOINT)] = lambda _: httpx.Response(
            200, headers=headers, stream=Stream(event),
        )
        return httpx.Response(200, headers=headers, stream=stream)

    mock.special['querySportRecords'] = start
    out = mock.run()
    assert mock.log[-2:] == ['querySportRecords', ('GET', DEFAULT_ENDPOINT)]
    assert len(mock.log) == mock.budget.requests == 9 and stream.closed
    assert out['summaries'] == 1 and out['stop'] == 'budget'
    assert not out['provider_failure'] and out['fit_acquisition']['attempted'] == 0


def test_cleanup_denial_keeps_completed_rpc(queue):
    commands, _ = queue
    mock = MockCoros(commands, max_requests=9, session=True)
    out = mock.run()
    assert ('DELETE', DEFAULT_ENDPOINT) not in mock.log
    assert len(mock.log) == 9 and out['summaries'] == 5 and out['stop'] == 'budget'


def test_rolling_fit_quota_still_denies_51st_post(queue):
    from coaching.coros_quota import reserve_fit

    commands, now = queue
    for _ in range(50):
        reserve_fit(commands.store, now['now'])
    mock = MockCoros(commands)
    out = mock.run()
    assert out['stop'] == 'fit_quota' and out['fit_acquisition']['attempted'] == 0
    assert mock.log[-1] == 'tools/list:2' and 'downloadActivityFitFiles' not in mock.log
    assert len(commands.store.get_state('coros:fit_quota')['reservations']) == 50


def test_sdk_redirect_uses_same_request_budget(queue):
    commands, _ = queue
    mock = MockCoros(commands, max_requests=9)

    def redirect(_):
        del mock.special['querySportRecords']
        return httpx.Response(307, headers={'Location': DEFAULT_ENDPOINT})

    mock.special['querySportRecords'] = redirect
    result = mock.run()
    assert mock.log[-2:] == ['querySportRecords', 'querySportRecords']
    assert len(mock.log) == 9 and result['summaries'] == 5 and result['stop'] == 'budget'


@pytest.mark.parametrize('rate_limited', [False, True])
def test_scheduler_distinguishes_budget_and_cooldown(queue, monkeypatch, rate_limited):
    from coaching import coros_commands, coros_connection, provider_jobs
    from coaching.sync import Scheduler

    commands, now = queue
    mock = MockCoros(commands)
    if rate_limited:
        mock.special[('GET', DEFAULT_ENDPOINT)] = lambda _: httpx.Response(
            429, headers={'Retry-After': '1200'},
        )
    monkeypatch.setattr(coros_commands, 'CorosTransportBudget',
                        lambda: CorosTransportBudget(max_requests=1))

    def invoke(*args, **kwargs):
        return coros_connection.invoke_coros_operation(*args, test_transport=mock.transport,
                                                       **kwargs)

    monkeypatch.setattr(provider_jobs, 'invoke_coros_operation', invoke)
    clock = lambda: datetime.fromtimestamp(now['now'], UTC)  # noqa: E731
    settings = SimpleNamespace(data_dir=commands.data_dir, strava_client_id=None,
                               strava_client_secret=None)
    jobs = provider_jobs.provider_jobs(settings, commands.store, clock=clock)
    scheduler = Scheduler(commands.store, commands.data_dir / '.writer.lock', clock=clock)
    scheduler.set_enabled('coros', True)  # Isolated temporary test database only.
    result = scheduler.run_due(jobs, include_reports=True)['coros']
    assert (result['outcome'] == 'failed') == rate_limited
    assert result['report']['provider_failure'] == rate_limited
    assert result['report']['stop'] == ('provider_cooldown' if rate_limited else 'budget')
    assert len(mock.log) == 1 and 'synthetic' not in json.dumps(result)
    if rate_limited:
        status = scheduler.status()['coros']
        assert datetime.fromisoformat(status['retry_after_at']).timestamp() == now['now'] + 1200


def test_fit_redirect_uses_remaining_budget(tmp_path):
    calls = []
    budget = CorosTransportBudget(max_requests=2)
    budget.admit()  # An earlier MCP exchange.

    def response(request):
        calls.append(request.url.path)
        return httpx.Response(307, headers={'location': '/final'})

    with pytest.raises(CorosBudgetStop, match='requests'):
        download_fit('https://example.com/start', tmp_path / 'file.fit', {'example.com'},
                     resolver=public_resolver, test_transport=httpx.MockTransport(response),
                     budget=budget)
    assert calls == ['/start']
    assert not (tmp_path / 'file.fit').exists()
