import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from coaching.coros_connection import (
    DEFAULT_ENDPOINT,
    CorosConnectionError,
    McpSdkProtocol,
    OAuthMetadata,
    PrivateConnectionStore,
    _LoopbackCallback,
    _requested_scope,
    _safe_inventory,
    _validate_endpoint,
    _validate_metadata,
)
from coaching.oauth import TokenStore


@pytest.mark.parametrize('tool', ['querySportRecords', 'downloadActivityFitFiles'])
@pytest.mark.parametrize('failure', ['missing', 'mismatch', 401, 403, 429])
def test_installed_mcp_operation_preserves_classification(tmp_path, metadata, tool, failure):
    from coaching.coros_connection import (
        CorosAuthError,
        CorosCooldown,
        CorosSchemaError,
        McpOperation,
    )

    protocol = McpSdkProtocol(timeout_seconds=2)
    store = PrivateConnectionStore(tmp_path, metadata, protocol)
    store._save({'token': {'access_token': 'synthetic-access', 'token_type': 'Bearer'}})
    methods = []

    def respond(request):
        assert str(request.url) == DEFAULT_ENDPOINT
        message = json.loads(request.content)
        method = message['method']
        methods.append(method)
        if method == 'initialize':
            result = dict(protocolVersion=message['params']['protocolVersion'],
                          capabilities={}, serverInfo=dict(name='synthetic', version='1'))
        elif method == 'notifications/initialized':
            return httpx.Response(202)
        elif method == 'tools/list':
            schema = {'type': 'object'}
            if failure == 'mismatch':
                schema['required'] = ['syntheticRequiredField']
            result = {'tools': [] if failure == 'missing' else [
                {'name': tool, 'inputSchema': schema},
            ]}
        else:
            assert method == 'tools/call' and isinstance(failure, int)
            return httpx.Response(failure, headers={'Retry-After': '1200'})
        return httpx.Response(200, json={'jsonrpc': '2.0', 'id': message['id'], 'result': result})

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
        await protocol.run(DEFAULT_ENDPOINT, metadata, store, interactive=False, print_url=False,
                           http_client=client, operation=McpOperation(tool, {}))

    expected = {401: CorosAuthError, 403: CorosAuthError, 429: CorosCooldown}.get(
        failure, CorosSchemaError,
    )
    with pytest.raises(expected) as err:
        asyncio.run(asyncio.wait_for(run(), 3))
    assert 'initialize' in methods and 'tools/list' in methods
    assert ('tools/call' in methods) == isinstance(failure, int)
    assert 'synthetic' not in str(err.value)
    if failure == 429:
        assert err.value.seconds == 1200


def test_mcp_metadata_discovery_preserves_rate_limit():
    from coaching.coros_connection import CorosCooldown

    protocol = McpSdkProtocol(timeout_seconds=2)

    def respond(request):
        assert str(request.url) == DEFAULT_ENDPOINT and request.method == 'GET'
        return httpx.Response(429, headers={'Retry-After': '1200'})

    def client(**kwargs):
        return httpx.AsyncClient(transport=httpx.MockTransport(respond), **kwargs)

    protocol.httpx = SimpleNamespace(AsyncClient=client)
    with pytest.raises(CorosCooldown) as err:
        asyncio.run(protocol.discover(DEFAULT_ENDPOINT))
    assert err.value.seconds == 1200


@pytest.fixture
def metadata() -> OAuthMetadata:
    return OAuthMetadata(
        resource=DEFAULT_ENDPOINT,
        issuer="https://auth.coros.com",
        authorization_endpoint="https://auth.coros.com/authorize",
        token_endpoint="https://auth.coros.com/token",
        registration_endpoint="https://auth.coros.com/register",
        scopes=("mcp", "mcp:write"),
    )


class _Token:
    def __init__(self, **values):
        self.__dict__.update(values)

    @classmethod
    def model_validate(cls, values):
        return cls(**values)

    def model_dump(self, **_kwargs):
        return dict(self.__dict__)


def _storage_sdk():
    return SimpleNamespace(OAuthToken=_Token, OAuthClientInformationFull=_Token)


def test_inventory_and_schema_provenance_are_safe(metadata, tmp_path):
    store = PrivateConnectionStore(tmp_path, metadata, _storage_sdk())
    from coaching.coros_connection import _save_schemas

    tools = [
        {
            "name": "querySportRecords",
            "inputSchema": {"type": "object", "properties": {"date": {"type": "string"}}},
        }
    ]
    _save_schemas(store, tmp_path, tools, "1.2.3")

    raw = json.loads((tmp_path / "raw" / "coros-mcp-tools.json").read_text())
    assert raw["resource"] == DEFAULT_ENDPOINT
    assert raw["issuer"] == metadata.issuer
    assert raw["server_version"] == "1.2.3"
    assert raw["tools"] == tools
    assert _safe_inventory(tools) == [
        {"name": "querySportRecords", "input_type": "object", "output_type": "unknown"}
    ]


@pytest.mark.parametrize(
    "endpoint",
    ["http://mcp.coros.com/mcp", "https://evil.example/mcp", "https://mcp.coros.com/other"],
)
def test_only_documented_https_endpoints_are_accepted(endpoint):
    with pytest.raises(CorosConnectionError, match="endpoint|could not be completed"):
        _validate_endpoint(endpoint)


def test_metadata_and_scopes_fail_closed(metadata):
    assert _validate_metadata(DEFAULT_ENDPOINT, metadata) == metadata
    assert _requested_scope(metadata.scopes) == "mcp"
    with pytest.raises(CorosConnectionError, match="read scope"):
        _requested_scope(())
    with pytest.raises(CorosConnectionError, match="read scope"):
        _requested_scope(("mcp", "read"))
    with pytest.raises(CorosConnectionError, match="hosted"):
        _validate_metadata(
            DEFAULT_ENDPOINT,
            OAuthMetadata(
                DEFAULT_ENDPOINT,
                "https://auth.example/",
                "https://auth.example/authorize",
                "https://auth.example/token",
                scopes=("mcp",),
            ),
        )


def test_token_store_restores_remaining_expiry_and_client_binding(metadata, tmp_path, monkeypatch):
    sdk = _storage_sdk()
    store = PrivateConnectionStore(tmp_path, metadata, sdk)
    now = 1_700_000_000
    monkeypatch.setattr("coaching.coros_connection.time.time", lambda: now)
    asyncio.run(
        store.set_tokens(
            sdk.OAuthToken(
                access_token="access", refresh_token="refresh", expires_in=120, scope="mcp"
            )
        )
    )

    token = asyncio.run(store.get_tokens())
    assert 118 <= token.expires_in <= 120
    persisted = TokenStore(tmp_path / "tokens" / "coros-mcp.json").get("coros_mcp_connection")
    assert persisted["resource"] == DEFAULT_ENDPOINT
    assert persisted["issuer"] == metadata.issuer
    assert persisted["token"]["expires_at"] == now + 120

    TokenStore(tmp_path / "tokens" / "coros-mcp.json").save(
        "coros_mcp_connection",
        {
            "resource": DEFAULT_ENDPOINT,
            "issuer": "https://other.coros.com",
            "token": None,
            "client": None,
        },
    )
    with pytest.raises(CorosConnectionError, match="different authorization server"):
        asyncio.run(store.get_tokens())


def test_callback_accepts_optional_iss_but_rejects_mismatched_issuer():
    callback = _LoopbackCallback(timeout=1)
    callback._callback = "/callback?code=code&state=state"
    callback._event.set()
    callback.start()
    assert asyncio.run(callback.callback("https://auth.coros.com")) == ("code", "state")
    assert not callback._thread.is_alive()

    callback = _LoopbackCallback(timeout=1)
    callback._callback = "/callback?code=code&state=state&iss=https%3A%2F%2Fevil.example"
    callback._event.set()
    callback.start()
    with pytest.raises(CorosConnectionError, match="invalid"):
        asyncio.run(callback.callback("https://auth.coros.com"))
    assert not callback._thread.is_alive()


def test_run_vets_injected_client_and_closes_loopback_on_connection_failure(metadata, tmp_path):
    protocol = McpSdkProtocol(timeout_seconds=1)
    store = PrivateConnectionStore(tmp_path, metadata, protocol)
    observed: dict[str, object] = {}

    class Client:
        auth = None

        def __init__(self):
            self.event_hooks = {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

    @asynccontextmanager
    async def failing_streamable(_endpoint, *, http_client):
        observed["auth"] = http_client.auth
        guard = http_client.event_hooks["request"][-1]
        with pytest.raises(CorosConnectionError, match="unapproved request"):
            await guard(httpx.Request("GET", "http://127.0.0.1/private"))
        with pytest.raises(CorosConnectionError, match="bearer tokens"):
            await guard(
                httpx.Request(
                    "POST", metadata.token_endpoint, headers={"Authorization": "Bearer synthetic"}
                )
            )
        await guard(httpx.Request("POST", metadata.token_endpoint))
        raise RuntimeError("connection failed")
        yield  # pragma: no cover

    protocol.streamable_http_client = failing_streamable
    client = Client()
    with pytest.raises(RuntimeError, match="connection failed"):
        asyncio.run(
            protocol.run(
                DEFAULT_ENDPOINT,
                metadata,
                store,
                interactive=True,
                print_url=True,
                http_client=client,
            )
        )

    assert isinstance(observed["auth"], protocol.OAuthClientProvider)
    callback = str(observed["auth"].context.client_metadata.redirect_uris[0])
    assert callback.startswith("http://127.0.0.1:")


def test_sdk_oauth_pkce_registration_token_exchange_and_refresh(metadata, tmp_path):
    """Exercise mcp 1.30.0 OAuthClientProvider via MockTransport, never a browser/network."""
    protocol = McpSdkProtocol(timeout_seconds=1)
    store = PrivateConnectionStore(tmp_path, metadata, protocol)
    observed: dict[str, object] = {"requests": [], "authorization": []}

    async def redirect_handler(url: str) -> None:
        query = parse_qs(urlparse(url).query)
        observed["authorization"].append(query)
        assert query["response_type"] == ["code"]
        assert query["scope"] == ["mcp"]
        assert query["resource"] == [DEFAULT_ENDPOINT]
        assert query["code_challenge_method"] == ["S256"]
        assert len(query["state"][0]) >= 32
        assert len(query["code_challenge"][0]) == 43

    async def callback_handler() -> tuple[str, str | None]:
        return "authorization-code", observed["authorization"][0]["state"][0]

    def responder(request: httpx.Request) -> httpx.Response:
        observed["requests"].append(request)
        url = str(request.url)
        if url == DEFAULT_ENDPOINT:
            if request.headers.get("Authorization") in {
                "Bearer first-access",
                "Bearer fresh-access",
            }:
                return httpx.Response(200, json={"ok": True}, request=request)
            return httpx.Response(
                401,
                headers={
                    "WWW-Authenticate": 'Bearer resource_metadata="https://mcp.coros.com/.well-known/oauth-protected-resource/mcp"'
                },
                request=request,
            )
        if url == "https://mcp.coros.com/.well-known/oauth-protected-resource/mcp":
            return httpx.Response(
                200,
                json={
                    "resource": DEFAULT_ENDPOINT,
                    "authorization_servers": [metadata.issuer],
                    "scopes_supported": ["mcp"],
                },
                request=request,
            )
        if url == "https://auth.coros.com/.well-known/oauth-authorization-server":
            return httpx.Response(
                200,
                json={
                    "issuer": metadata.issuer,
                    "authorization_endpoint": metadata.authorization_endpoint,
                    "token_endpoint": metadata.token_endpoint,
                    "registration_endpoint": metadata.registration_endpoint,
                    "scopes_supported": ["mcp"],
                },
                request=request,
            )
        if url == metadata.registration_endpoint:
            registration = json.loads(request.content)
            assert registration["scope"] == "mcp"
            assert registration["redirect_uris"] == ["http://127.0.0.1:1/callback"]
            return httpx.Response(
                201,
                json={
                    "client_id": "client-id",
                    "redirect_uris": registration["redirect_uris"],
                    "scope": "mcp",
                    "token_endpoint_auth_method": "none",
                },
                request=request,
            )
        if url == metadata.token_endpoint:
            form = parse_qs(request.content.decode())
            if form["grant_type"] == ["authorization_code"]:
                assert form == {
                    "grant_type": ["authorization_code"],
                    "code": ["authorization-code"],
                    "redirect_uri": ["http://127.0.0.1:1/callback"],
                    "client_id": ["client-id"],
                    "code_verifier": [form["code_verifier"][0]],
                    "resource": [DEFAULT_ENDPOINT],
                }
                assert len(form["code_verifier"][0]) == 128
                return httpx.Response(
                    200,
                    json={
                        "access_token": "first-access",
                        "refresh_token": "first-refresh",
                        "expires_in": 0,
                        "scope": "mcp",
                    },
                    request=request,
                )
            assert form == {
                "grant_type": ["refresh_token"],
                "refresh_token": ["first-refresh"],
                "client_id": ["client-id"],
                "resource": [DEFAULT_ENDPOINT],
            }
            return httpx.Response(
                200,
                json={
                    "access_token": "fresh-access",
                    "refresh_token": "fresh-refresh",
                    "expires_in": 3600,
                    "scope": "mcp",
                },
                request=request,
            )
        raise AssertionError(f"unexpected SDK request: {request.method} {url}")

    async def exercise() -> None:
        provider = protocol.OAuthClientProvider(
            DEFAULT_ENDPOINT,
            protocol.OAuthClientMetadata(
                redirect_uris=["http://127.0.0.1:1/callback"], scope="mcp"
            ),
            store,
            redirect_handler=redirect_handler,
            callback_handler=callback_handler,
            timeout=1,
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(responder), auth=provider
        ) as client:
            first = await client.get(DEFAULT_ENDPOINT)
            assert first.status_code == 200
            second = await client.get(DEFAULT_ENDPOINT)
            assert second.status_code == 200

    asyncio.run(exercise())
    requests = observed["requests"]
    assert [request.method for request in requests] == [
        "GET",
        "GET",
        "GET",
        "POST",
        "POST",
        "GET",
        "POST",
        "GET",
    ]
    assert [str(request.url) for request in requests].count(metadata.registration_endpoint) == 1
    assert [str(request.url) for request in requests].count(metadata.token_endpoint) == 2
    persisted = TokenStore(tmp_path / "tokens" / "coros-mcp.json").get("coros_mcp_connection")
    assert persisted["client"]["client_id"] == "client-id"
    assert persisted["client"]["issuer"] == metadata.issuer
    assert persisted["token"]["access_token"] == "fresh-access"
    assert persisted["token"]["refresh_token"] == "fresh-refresh"
