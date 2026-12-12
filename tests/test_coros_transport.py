"""Exercise real MCP/HTTPX with synthetic transport and SQLite only."""

import asyncio
import gzip
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest
from test_coros_fit_delivery import embedded_fit
from test_download_security import public_resolver
from test_provider_jobs import DAY1, pairs, rows
from test_provider_jobs import queue as queue_fixture
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommands
from coaching.coros_connection import (
    DEFAULT_ENDPOINT,
    McpSdkProtocol,
    OAuthMetadata,
    PrivateConnectionStore,
)
from coaching.coros_queue import sync_coros
from coaching.coros_transport import CorosBudgetStop, CorosTransportBudget
from coaching.downloads import download_fit

queue = queue_fixture


class Stream(httpx.AsyncByteStream):
    def __init__(self, *chunks):
        self.closed = False
        self.chunks = chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            if isinstance(chunk, Exception):
                raise chunk
            yield chunk

    async def aclose(self):
        self.closed = True


class MockCoros:
    issuer = 'https://auth.coros.com'
    prm = 'https://mcp.coros.com/.well-known/oauth-protected-resource/mcp'
    asm = issuer + '/.well-known/oauth-authorization-server'
    token = issuer + '/token'

    def __init__(self, commands, *, max_requests=120, refresh=False, session=False, **limits):
        self.log = []
        self.labels = ['a', 'b', 'c', 'd', 'e']
        self.special = {}
        self.session = session
        self.refresh = refresh
        self.budget = CorosTransportBudget(max_requests=max_requests, **limits)
        self.transport = httpx.MockTransport(self.respond)
        self.service = CorosCommands.connected(
            commands.data_dir, commands.store, transport=self.transport, budget=self.budget,
            clock=commands.clock, timeout_seconds=2,
        )
        protocol = McpSdkProtocol(timeout_seconds=2)
        metadata = OAuthMetadata(DEFAULT_ENDPOINT, self.issuer, self.issuer + '/authorize',
                                 self.token, None, ('mcp',))
        PrivateConnectionStore(commands.data_dir, metadata, protocol)._save({
            'token': {'access_token': 'synthetic', 'token_type': 'Bearer', **(
                {'expires_at': 1, 'refresh_token': 'synthetic-refresh'} if refresh else {}
            )},
            'client': {'client_id': 'synthetic-client',
                       'redirect_uris': ['http://127.0.0.1:1/callback'],
                       'token_endpoint_auth_method': 'none', 'issuer': self.issuer},
        })
        tool_file = commands.data_dir / 'raw/coros-mcp-tools.json'
        self.tools = json.loads(tool_file.read_text())['tools']

    def respond(self, request):
        url = str(request.url)
        message = {}
        if request.method == 'POST' and url == DEFAULT_ENDPOINT:
            message = json.loads(request.content)
            key = message['method']
            if key == 'tools/list' and message.get('params', {}).get('cursor'):
                key += ':2'
            elif key == 'tools/call':
                key = message['params']['name']
        else:
            key = (request.method, url)
        self.log.append(key)
        if key in self.special:
            return self.special[key](message)
        headers = {}
        if key == ('GET', DEFAULT_ENDPOINT):
            if request.headers.get('mcp-session-id'):
                return httpx.Response(405)
            return httpx.Response(401, headers={
                'WWW-Authenticate': f'Bearer resource_metadata="{self.prm}"',
            })
        if key == ('GET', self.prm):
            return httpx.Response(200, json={'resource': DEFAULT_ENDPOINT,
                                             'authorization_servers': [self.issuer]})
        if key == ('GET', self.asm):
            return httpx.Response(200, json={
                'issuer': self.issuer, 'authorization_endpoint': self.issuer + '/authorize',
                'token_endpoint': self.token, 'scopes_supported': ['mcp'],
            })
        if key == ('POST', self.token):
            assert b'grant_type=refresh_token' in request.content
            return httpx.Response(200, json={
                'access_token': 'synthetic-new', 'token_type': 'Bearer',
            })
        if key == ('DELETE', DEFAULT_ENDPOINT):
            return httpx.Response(200)
        if key == 'initialize':
            result = dict(protocolVersion=message['params']['protocolVersion'], capabilities={},
                          serverInfo={'name': 'mock', 'version': '1'})
            if self.session:
                headers['Mcp-Session-Id'] = 'synthetic-session'
        elif key == 'notifications/initialized':
            return httpx.Response(202)
        elif key == 'tools/list':
            result = dict(tools=self.tools[:1], nextCursor='pagination')
        elif key == 'tools/list:2':
            result = dict(tools=self.tools[1:])
        elif key == 'querySportRecords':
            result = {'content': [], 'structuredContent': {'activities': pairs(*self.labels)}}
        else:
            assert key == 'downloadActivityFitFiles'
            result = embedded_fit(minimal_fit())
            result['content'][0]['resource']['uri'] = 'urn:synthetic:fit'
        return httpx.Response(200, headers=headers,
                              json={'jsonrpc': '2.0', 'id': message['id'], 'result': result})

    def run(self):
        return sync_coros(self.service, start=DAY1, end=DAY1)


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


@pytest.mark.parametrize('local', [False, True])
def test_schema_references_never_retrieve(queue, monkeypatch, local):
    import urllib.request

    commands, _ = queue
    mock = MockCoros(commands)
    mock.labels = []
    attempts = []

    def trap(*args, **kwargs):
        attempts.append(True)
        raise AssertionError('unexpected external schema retrieval')

    monkeypatch.setattr(urllib.request, 'urlopen', trap)
    schema = mock.tools[0]['inputSchema']
    schema['$defs'] = {'date': {'type': 'string'}}
    schema['properties']['startDate'] = {
        '$ref': '#/$defs/date' if local else 'https://example.invalid/private-schema',
    }
    report = mock.run()
    assert not attempts
    assert ('querySportRecords' in mock.log) == local
    assert report['provider_failure'] != local
    assert 'private-schema' not in json.dumps(report)


def _final_event(message):
    rpc = {'jsonrpc': '2.0', 'id': message['id'], 'result': {
        'content': [], 'structuredContent': {'activities': pairs('completed')},
    }}
    return b'event: message\ndata: ' + json.dumps(rpc).encode() + b'\n\n'


@pytest.mark.parametrize(('mode', 'accepted'), [
    ('short', True), ('missing_trailer', True), ('bom', True),
    ('over_length', False), ('bad_trailer', False), ('trailing_data', False),
    ('known_missing_trailer', False),
])
def test_final_sse_event_framing_policy(queue, mode, accepted):
    commands, _ = queue
    mock = MockCoros(commands, max_requests=8)
    streams = []

    def respond(message):
        data = _final_event(message)
        headers = {'Content-Type': 'text/event-stream'}
        if mode == 'short':
            headers['Content-Length'] = str(len(data) + 20)
        elif mode == 'over_length':
            headers['Content-Length'] = str(len(data) - 1)
        elif mode == 'bom':
            data = b'\xef\xbb\xbf' + data
        else:
            headers['Content-Encoding'] = 'gzip'
            data = gzip.compress(data)
            if mode in ('missing_trailer', 'known_missing_trailer'):
                data = data[:-8]
                if mode == 'known_missing_trailer':
                    headers['Content-Length'] = str(len(data))
            elif mode == 'bad_trailer':
                data = data[:-8] + bytes([data[-8] ^ 1]) + data[-7:]
            else:
                data += b'unexpected'
        streams.append(Stream(data))
        return httpx.Response(200, headers=headers, stream=streams[-1])

    mock.special['querySportRecords'] = respond
    report = mock.run()
    assert streams[0].closed
    assert report['summaries'] == int(accepted)
    assert report['provider_failure'] != accepted
    assert report['fit_acquisition']['attempted'] == 0
    assert mock.budget.requests == 8


def test_completed_sse_survives_stalled_delete(queue, monkeypatch):
    from coaching import coros_connection

    commands, _ = queue
    mock = MockCoros(commands, session=True)
    mock.service = CorosCommands.connected(
        commands.data_dir, commands.store, transport=mock.transport, budget=mock.budget,
        clock=commands.clock, timeout_seconds=0.15,
    )
    monkeypatch.setattr(coros_connection, '_CLEANUP_SECONDS', 0.25)
    streams = []
    delete = []

    def respond(message):
        streams.append(Stream(_final_event(message)))
        return httpx.Response(200, headers={'Content-Type': 'text/event-stream'},
                              stream=streams[-1])

    async def stalled_delete(_):
        delete.append('started')
        try:
            await asyncio.Event().wait()
        finally:
            delete.append('unwound')

    mock.special['querySportRecords'] = respond
    mock.special[('DELETE', DEFAULT_ENDPOINT)] = stalled_delete
    base_respond = mock.transport.handler

    async def handler(request):
        outcome = base_respond(request)
        return await outcome if asyncio.iscoroutine(outcome) else outcome

    mock.transport.handler = handler
    assert mock.service.history(DAY1, DAY1) == pairs('completed')
    assert delete == ['started', 'unwound'] and streams[0].closed
    assert rows(commands)[0][:3] == ('completed', 'pending', 0)
    assert mock.budget.requests == len(mock.log)


@pytest.mark.parametrize('expired', [False, True])
def test_inflight_timeout_classifies_known_budget_expiry(queue, expired):
    commands, _ = queue
    now = [0]
    mock = MockCoros(commands, clock=lambda: now[0], seconds=1)
    mock.service = CorosCommands.connected(
        commands.data_dir, commands.store, transport=mock.transport, budget=mock.budget,
        clock=commands.clock, timeout_seconds=0.15,
    )

    class Stalled(Stream):
        async def __aiter__(self):
            yield b': heartbeat\n\n'
            if expired:
                now[0] = 2
            await asyncio.Event().wait()

    stream = Stalled()
    mock.special['querySportRecords'] = lambda _: httpx.Response(
        200, headers={'Content-Type': 'text/event-stream'}, stream=stream,
    )
    report = mock.run()
    assert stream.closed and report['summaries'] == 0
    assert report['provider_failure'] != expired
    assert report.get('budget_reason') == ('time' if expired else None)
    assert report['fit_acquisition']['attempted'] == 0


def test_failed_foreground_skips_delete_and_joins_sdk_tasks(queue):
    from coaching.coros_connection import McpOperation, _invoke_operation_async

    commands, _ = queue
    mock = MockCoros(commands, session=True)
    events = []

    class Stalled(Stream):
        async def __aiter__(self):
            events.append('sse-start')
            yield b': heartbeat\n\n'
            await asyncio.Event().wait()

        async def aclose(self):
            await asyncio.sleep(0)
            events.append('sse-closed')
            await super().aclose()

    async def handler(request):
        if request.method == 'DELETE':
            events.append('delete-start')
            await asyncio.sleep(0.16)
            return httpx.Response(204)
        return mock.respond(request)

    mock.special['querySportRecords'] = lambda _: httpx.Response(
        200, headers={'Content-Type': 'text/event-stream'}, stream=Stalled(),
    )

    async def run():
        before = asyncio.all_tasks()
        loop = asyncio.get_running_loop()
        start = loop.time()
        with pytest.raises(TimeoutError):
            await _invoke_operation_async(
                commands.data_dir, McpOperation('querySportRecords', {}),
                endpoint=DEFAULT_ENDPOINT, timeout_seconds=0.06,
                budget=mock.budget, test_transport=httpx.MockTransport(handler),
            )
        assert events == ['sse-start', 'sse-closed']
        assert loop.time() - start < 0.21
        assert asyncio.all_tasks() == before
        assert asyncio.current_task().cancelling() == 0

    asyncio.run(run())


@pytest.mark.parametrize('external', [False, True])
def test_cleanup_deadline_does_not_mask_external_cancellation(queue, monkeypatch, external):
    from coaching import coros_connection

    commands, _ = queue
    mock = MockCoros(commands, session=True)
    monkeypatch.setattr(coros_connection, '_CLEANUP_SECONDS', 0.04)
    events = []
    streams = []

    def respond(message):
        streams.append(Stream(_final_event(message)))
        return httpx.Response(200, headers={'Content-Type': 'text/event-stream'},
                              stream=streams[-1])

    mock.special['querySportRecords'] = respond

    async def run():
        baseline = asyncio.all_tasks()

        async def handler(request):
            if request.method != 'DELETE':
                return mock.respond(request)
            events.append('delete-start')
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                events.append('delete-cancelled')
                if external:
                    owner.cancel('external')
                    await asyncio.sleep(0)
                raise
            finally:
                events.append('delete-unwound')

        owner = asyncio.create_task(coros_connection._invoke_operation_async(
            commands.data_dir, coros_connection.McpOperation('querySportRecords', {}),
            endpoint=DEFAULT_ENDPOINT, timeout_seconds=2, budget=mock.budget,
            test_transport=httpx.MockTransport(handler),
        ))
        if external:
            with pytest.raises(asyncio.CancelledError, match='external'):
                await owner
            assert owner.cancelled() and owner.cancelling() == 1  # Only the caller's cancel.
        else:
            result = await owner
            assert result['structuredContent']['activities'] == pairs('completed')
            assert owner.cancelling() == 0
        assert asyncio.all_tasks() == baseline
        assert events == ['delete-start', 'delete-cancelled', 'delete-unwound']
        assert streams[0].closed

    asyncio.run(run())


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
