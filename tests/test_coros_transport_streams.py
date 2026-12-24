"""Exercise MCP schema references and SSE lifecycle with synthetic transport."""

import asyncio
import gzip
import json

import httpx
import pytest
from _coros_transport_support import MockCoros, Stream
from test_provider_jobs import DAY1, pairs, rows
from test_provider_jobs import queue as queue_fixture

from coaching.coros_commands import CorosCommands
from coaching.coros_connection import DEFAULT_ENDPOINT

queue = queue_fixture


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
