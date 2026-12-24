"""Shared synthetic MCP transport and stream for COROS tests."""

import json

import httpx
from test_coros_fit_delivery import embedded_fit
from test_provider_jobs import DAY1, pairs
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommands
from coaching.coros_connection import (
    DEFAULT_ENDPOINT,
    McpSdkProtocol,
    OAuthMetadata,
    PrivateConnectionStore,
)
from coaching.coros_queue import sync_coros
from coaching.coros_transport import CorosTransportBudget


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
