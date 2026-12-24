"""Read-only COROS MCP authorization and tool-schema discovery.

No MCP tools are invoked here: the connection is used solely for ``initialize``
and paginated ``tools/list``.  OAuth metadata is discovered only from approved
COROS hosts and credentials are private local state.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import os
import secrets
import threading
import time
import webbrowser
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .coros_quota import CorosFitQuotaExceeded
from .coros_transport import (
    CorosBudgetStop,
    CorosTransportBudget,
    bound_response,
)
from .coros_transport import (
    CorosConnectionError as CorosConnectionError,
)
from .coros_transport import (
    CorosCooldown as CorosCooldown,
)
from .oauth import TokenStore

DEFAULT_ENDPOINT = "https://mcp.coros.com/mcp"
ALLOWED_ENDPOINTS = frozenset(
    {
        DEFAULT_ENDPOINT,
        "https://mcpcn.coros.com/mcp",
        "https://mcpeu.coros.com/mcp",
        "https://mcpus.coros.com/mcp",
    }
)
_TIMEOUT_SECONDS = 300.0
_CLEANUP_SECONDS = 1.0
_MAX_TOOL_PAGES = 100


class CorosAuthError(CorosConnectionError):
    """Stored authorization is missing or rejected."""


class CorosSchemaError(CorosConnectionError):
    """The approved operation does not match the advertised schema."""


APPROVED_OPERATION_TOOLS = frozenset(
    {
        "querySportRecords",
        "getActivityDetail",
        "queryActivityLapData",
        "downloadActivityFitFiles",
        "queryActivityFitFileDownloadUrls",
    }
)


@dataclass(frozen=True)
class McpOperation:
    """An application-selected, read-only MCP invocation descriptor."""

    tool_name: str
    arguments: dict[str, Any]

    def __post_init__(self) -> None:
        if self.tool_name not in APPROVED_OPERATION_TOOLS:
            raise CorosConnectionError("COROS operation is not approved")
        if not isinstance(self.arguments, dict):
            raise CorosConnectionError("COROS operation arguments are invalid")


@dataclass(frozen=True)
class OAuthMetadata:
    resource: str
    issuer: str
    authorization_endpoint: str
    token_endpoint: str
    registration_endpoint: str | None = None
    scopes: tuple[str, ...] = ()


def _canonical_url(value: str) -> str:
    parsed = urlparse(value)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.port not in (None, 443)
    ):
        raise CorosConnectionError("COROS connection could not be completed")
    return parsed._replace(fragment="").geturl().rstrip("/")


def _is_coros_host(url: str) -> bool:
    host = urlparse(url).hostname
    return bool(host and (host == "coros.com" or host.endswith(".coros.com")))


def _validate_endpoint(endpoint: str) -> str:
    value = _canonical_url(endpoint)
    if value not in ALLOWED_ENDPOINTS:
        raise CorosConnectionError("COROS endpoint is not an approved documented endpoint")
    return value


def _requested_scope(scopes: tuple[str, ...]) -> str:
    """Select recognized MCP access; application policy forbids tool execution."""
    read_scopes = tuple(scope for scope in scopes if "write" not in scope.lower())
    # COROS advertises mcp.tools for MCP access; it is not a read-only grant.
    # This adapter enforces discovery-only behavior by never invoking tools.
    required = tuple(
        scope for scope in read_scopes if scope.lower() in {"mcp", "read", "mcp:read", "mcp.tools"}
    )
    if len(required) != 1:
        raise CorosConnectionError(
            "COROS authorization challenge did not identify one required read scope"
        )
    return required[0]


def _validate_metadata(endpoint: str, metadata: OAuthMetadata) -> OAuthMetadata:
    resource = _canonical_url(metadata.resource)
    issuer = _canonical_url(metadata.issuer)
    authorization_endpoint = _canonical_url(metadata.authorization_endpoint)
    token_endpoint = _canonical_url(metadata.token_endpoint)
    registration_endpoint = (
        _canonical_url(metadata.registration_endpoint) if metadata.registration_endpoint else None
    )
    if resource != endpoint:
        raise CorosConnectionError(
            "COROS authorization metadata does not match the requested resource"
        )
    if not all(_is_coros_host(url) for url in (issuer, authorization_endpoint, token_endpoint)):
        raise CorosConnectionError("COROS authorization metadata is not hosted by COROS")
    if registration_endpoint and not _is_coros_host(registration_endpoint):
        raise CorosConnectionError("COROS authorization metadata is not hosted by COROS")
    if urlparse(authorization_endpoint).path in {"", "/"} or urlparse(token_endpoint).path in {
        "",
        "/",
    }:
        raise CorosConnectionError("COROS authorization metadata is incomplete")
    scopes = tuple(scope for scope in metadata.scopes if isinstance(scope, str) and scope)
    return OAuthMetadata(
        resource, issuer, authorization_endpoint, token_endpoint, registration_endpoint, scopes
    )


class PrivateConnectionStore:
    """TokenStore-backed SDK storage bound to exactly one resource and issuer."""

    _KEY = "coros_mcp_connection"

    def __init__(self, data_dir: Path, metadata: OAuthMetadata, sdk: Any):
        self._tokens = TokenStore(data_dir / "tokens" / "coros-mcp.json")
        self._metadata, self._sdk = metadata, sdk

    def _load(self) -> dict[str, Any]:
        state = self._tokens.get(self._KEY)
        if state is None:
            return {}
        if (
            not isinstance(state, dict)
            or state.get("resource") != self._metadata.resource
            or state.get("issuer") != self._metadata.issuer
        ):
            raise CorosAuthError(
                "stored COROS credentials belong to a different authorization server"
            )
        if not isinstance(state.get("token"), (dict, type(None))) or not isinstance(
            state.get("client"), (dict, type(None))
        ):
            raise CorosAuthError("stored COROS credentials are invalid")
        return state

    def _save(self, state: dict[str, Any]) -> None:
        state.update({"resource": self._metadata.resource, "issuer": self._metadata.issuer})
        self._tokens.save(self._KEY, state)

    async def get_tokens(self) -> Any:
        token = self._load().get("token")
        if not token:
            return None
        token = dict(token)
        expires_at = token.pop("expires_at", None)
        if expires_at is not None:
            token["expires_in"] = max(0, int(expires_at) - int(time.time()))
        return self._sdk.OAuthToken.model_validate(token)

    async def set_tokens(self, tokens: Any) -> None:
        state = self._load()
        token = tokens.model_dump(mode="json", exclude_none=True)
        if token.get("expires_in") is not None:
            token["expires_at"] = int(time.time()) + int(token["expires_in"])
        state["token"] = token
        self._save(state)

    async def get_client_info(self) -> Any:
        client = self._load().get("client")
        return self._sdk.OAuthClientInformationFull.model_validate(client) if client else None

    async def set_client_info(self, client_info: Any) -> None:
        state = self._load()
        client = client_info.model_dump(mode="json", exclude_none=True)
        client["issuer"] = self._metadata.issuer
        state["client"] = client
        self._save(state)

    def has_tokens(self) -> bool:
        return bool(self._load().get("token"))


def _save_schemas(
    store: PrivateConnectionStore,
    data_dir: Path,
    tools: list[dict[str, Any]],
    server_version: str | None,
) -> None:
    """Write schemas atomically with a unique owner-only temporary file."""
    path = data_dir / "raw" / "coros-mcp-tools.json"
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    payload = {
        "resource": store._metadata.resource,
        "issuer": store._metadata.issuer,
        "acquired_at": int(time.time()),
        "server_version": server_version,
        "tools": tools,
    }
    temporary = path.parent / f".{path.name}.{secrets.token_hex(12)}.tmp"
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        path.chmod(0o600)
    finally:
        temporary.unlink(missing_ok=True)


def _safe_inventory(tools: list[dict[str, Any]]) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []
    for tool in tools:
        name = tool.get("name") if isinstance(tool, dict) else None
        if not isinstance(name, str) or not name:
            raise CorosConnectionError("COROS returned an invalid tool inventory")
        schema = tool.get("inputSchema", tool.get("input_schema", {}))
        result.append(
            {
                "name": name,
                "input_type": str(schema.get("type", "object"))
                if isinstance(schema, dict)
                else "object",
                "output_type": "unknown",
            }
        )
    return result


class _LoopbackCallback:
    def __init__(self, timeout: float):
        self._timeout, self._event, self._callback = timeout, threading.Event(), None

        class Handler(BaseHTTPRequestHandler):
            def do_GET(handler: Any) -> None:
                if urlparse(handler.path).path != "/callback":
                    handler.send_error(404)
                    return
                if self._callback is None:
                    self._callback = handler.path
                    self._event.set()
                    handler.send_response(200)
                    handler.end_headers()
                    handler.wfile.write(b"Authorization received. You can close this window.")
                else:
                    handler.send_error(409)

            def log_message(handler: Any, format: str, *args: Any) -> None:
                return

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self._server.timeout = min(timeout, 0.1)
        self._stopped = threading.Event()

        def serve() -> None:
            while not self._stopped.is_set() and not self._event.is_set():
                self._server.handle_request()

        self._thread = threading.Thread(target=serve, daemon=True)
        self.redirect_uri = f"http://127.0.0.1:{self._server.server_port}/callback"

    def start(self) -> None:
        self._thread.start()

    async def close(self) -> None:
        self._stopped.set()
        if self._thread.is_alive():
            await asyncio.to_thread(self._thread.join)
        self._server.server_close()

    async def callback(self, issuer: str) -> tuple[str, str | None]:
        try:
            received = await asyncio.to_thread(self._event.wait, self._timeout)
            if not received or not self._callback:
                raise CorosConnectionError("COROS authorization callback timed out")
            parsed = urlparse(self._callback)
            query = parse_qs(parsed.query)
            callback_issuer = query.get("iss")
            if (
                parsed.path != "/callback"
                or query.get("error")
                or len(query.get("code", [])) != 1
                or len(query.get("state", [])) != 1
                # RFC 9207 makes iss optional unless the authorization server requires it.
                # If supplied, it must bind this callback to the discovered issuer.
                or (callback_issuer is not None and callback_issuer != [issuer])
            ):
                raise CorosConnectionError("COROS authorization callback was invalid")
            return query["code"][0], query["state"][0]
        finally:
            await self.close()


class McpSdkProtocol:
    def __init__(self, *, timeout_seconds: float, budget=None, test_transport=None,
                 on_tool_admit=None):
        self.timeout_seconds = timeout_seconds
        self.budget = budget if budget is not None else CorosTransportBudget()
        self.test_transport = test_transport
        self.on_tool_admit = on_tool_admit
        try:
            import httpx
            from mcp.client.auth.oauth2 import OAuthClientProvider
            from mcp.client.session import ClientSession
            from mcp.client.streamable_http import streamable_http_client
            from mcp.shared.auth import (
                OAuthClientInformationFull,
                OAuthClientMetadata,
                OAuthToken,
                ProtectedResourceMetadata,
            )
            from mcp.shared.auth import OAuthMetadata as SdkOAuthMetadata
        except ImportError:
            raise CorosConnectionError(
                "COROS support requires the optional 'mcp' dependency"
            ) from None
        self.httpx, self.ClientSession, self.OAuthClientProvider = (
            httpx,
            ClientSession,
            OAuthClientProvider,
        )
        self.streamable_http_client = streamable_http_client
        self.OAuthToken, self.OAuthClientInformationFull, self.OAuthClientMetadata = (
            OAuthToken,
            OAuthClientInformationFull,
            OAuthClientMetadata,
        )
        self.SdkOAuthMetadata, self.ProtectedResourceMetadata = (
            SdkOAuthMetadata,
            ProtectedResourceMetadata,
        )

    async def discover(self, endpoint: str) -> OAuthMetadata:
        async def admit(request):
            self.budget.admit()

        async def check(response):
            self.budget.check_status(response.status_code, response.headers)
            bound_response(response, self.budget, lambda exc: None)

        async with self.httpx.AsyncClient(
            follow_redirects=False, timeout=self.timeout_seconds, trust_env=False,
            transport=self.test_transport, headers={'Accept-Encoding': 'gzip, identity'},
            event_hooks={'request': [admit], 'response': [check]},
        ) as client:
            response = await client.get(endpoint)
            if response.status_code == 403:
                raise CorosAuthError('COROS authorization was rejected')
            challenge = response.headers.get("WWW-Authenticate", "")
            marker = 'resource_metadata="'
            if response.status_code != 401 or marker not in challenge:
                raise CorosConnectionError("COROS authorization metadata is unavailable")
            metadata_url = challenge.split(marker, 1)[1].split('"', 1)[0]
            if not _is_coros_host(_canonical_url(metadata_url)):
                raise CorosConnectionError("COROS authorization metadata is not hosted by COROS")
            protected = await client.get(metadata_url)
            protected.raise_for_status()
            resource = protected.json()
            servers = resource.get("authorization_servers") if isinstance(resource, dict) else None
            if (
                not isinstance(servers, list)
                or len(servers) != 1
                or not isinstance(servers[0], str)
            ):
                raise CorosConnectionError("COROS authorization metadata is invalid")
            advertised_issuer = _canonical_url(servers[0])
            if not _is_coros_host(advertised_issuer):
                raise CorosConnectionError("COROS authorization metadata is not hosted by COROS")
            parsed = urlparse(advertised_issuer)
            metadata_url = f"{parsed.scheme}://{parsed.netloc}/.well-known/oauth-authorization-server{parsed.path.rstrip('/')}"
            oauth_response = await client.get(metadata_url)
            oauth_response.raise_for_status()
            oauth = oauth_response.json()
        if not isinstance(resource, dict) or not isinstance(oauth, dict):
            raise CorosConnectionError("COROS authorization metadata is invalid")
        issuer = _canonical_url(str(oauth.get("issuer", "")))
        if issuer != advertised_issuer:
            raise CorosConnectionError(
                "COROS authorization metadata issuer did not match discovery"
            )
        resource_endpoint = str(resource.get("resource", ""))
        if endpoint == DEFAULT_ENDPOINT:
            resource_endpoint = _validate_endpoint(resource_endpoint)
        else:
            resource_endpoint = endpoint
        return _validate_metadata(
            resource_endpoint,
            OAuthMetadata(
                str(resource.get("resource", "")),
                issuer,
                str(oauth.get("authorization_endpoint", "")),
                str(oauth.get("token_endpoint", "")),
                oauth.get("registration_endpoint"),
                tuple(resource.get("scopes_supported") or oauth.get("scopes_supported") or ()),
            ),
        )

    async def run(
        self,
        endpoint: str,
        metadata: OAuthMetadata,
        store: PrivateConnectionStore,
        *,
        interactive: bool,
        print_url: bool,
        http_client: Any | None = None,
        redirect_handler: Any | None = None,
        callback_handler: Any | None = None,
        operation: McpOperation | None = None,
        operation_deadline: float | None = None,
        require_bearer: bool = False,
    ) -> tuple[list[dict[str, Any]], str | None] | tuple[list[dict[str, Any]], str | None, Any]:
        """Initialize an MCP session and optionally perform one approved read operation.

        Tool schemas are always refreshed before a call; callers must supply an
        application-selected ``McpOperation`` rather than an arbitrary tool name.
        The optional handlers and client let protocol tests exercise the SDK OAuth flow
        without a browser or network; the CLI always uses the loopback callback.
        """
        if not store.has_tokens() and not interactive:
            raise CorosAuthError(
                "COROS authorization is required; run the interactive authorization command"
            )
        callback = (
            _LoopbackCallback(self.timeout_seconds)
            if interactive and callback_handler is None
            else None
        )
        requested_scope = _requested_scope(metadata.scopes)
        sdk_metadata = self.SdkOAuthMetadata(
            issuer=metadata.issuer,
            authorization_endpoint=metadata.authorization_endpoint,
            token_endpoint=metadata.token_endpoint,
            registration_endpoint=metadata.registration_endpoint,
            scopes_supported=[requested_scope],
        )
        protected = self.ProtectedResourceMetadata(
            resource=metadata.resource,
            authorization_servers=[metadata.issuer],
            scopes_supported=[requested_scope],
        )
        protected_metadata_url = f"{urlparse(endpoint).scheme}://{urlparse(endpoint).netloc}/.well-known/oauth-protected-resource{urlparse(endpoint).path}"
        oauth_metadata_url = f"{urlparse(metadata.issuer).scheme}://{urlparse(metadata.issuer).netloc}/.well-known/oauth-authorization-server{urlparse(metadata.issuer).path.rstrip('/')}"
        base_provider = self.OAuthClientProvider
        completed = None
        owner = asyncio.current_task()
        initial_cancels = owner.cancelling() if owner is not None else 0
        operation_timeout = asyncio.timeout_at(operation_deadline)

        def check_cleanup(request):
            if request.method == 'DELETE' and (
                completed is None or (owner is not None and owner.cancelling() > initial_cancels)
            ):
                raise CorosConnectionError('COROS session termination skipped')

        class VettedOAuthClientProvider(base_provider):
            def async_auth_flow(provider_self, request):
                # Reject before the SDK can acquire the OAuth lock or refresh.
                check_cleanup(request)
                return super().async_auth_flow(request)

            async def _initialize(provider_self: Any) -> None:
                await super()._initialize()
                tokens = provider_self.context.current_tokens
                if tokens is not None:
                    # MCP 1.30 loads tokens without restoring their expiry clock.
                    provider_self.context.update_token_expiry(tokens)

            async def _handle_refresh_response(provider_self: Any, response: Any) -> bool:
                from pydantic import ValidationError

                context = provider_self.context
                previous = context.current_tokens
                if response.status_code == 200 and previous is not None and previous.refresh_token:
                    try:
                        refreshed = self.OAuthToken.model_validate_json(await response.aread())
                    except ValidationError:
                        pass  # Let the SDK handle invalid responses as usual.
                    else:
                        if "refresh_token" not in refreshed.model_fields_set:
                            # An omitted token remains valid for this refresh grant only.
                            refreshed.refresh_token = previous.refresh_token
                            await context.storage.set_tokens(refreshed)
                            context.current_tokens = refreshed
                            context.update_token_expiry(refreshed)
                            return True
                return await super()._handle_refresh_response(response)

            async def _handle_protected_resource_response(
                provider_self: Any, response: Any
            ) -> bool:
                if _canonical_url(str(response.request.url)) != _canonical_url(
                    protected_metadata_url
                ):
                    raise CorosConnectionError(
                        "COROS SDK attempted unvetted authorization discovery"
                    )
                provider_self.context.protected_resource_metadata = protected
                provider_self.context.auth_server_url = metadata.issuer
                return True

            async def _handle_oauth_metadata_response(provider_self: Any, response: Any) -> None:
                if _canonical_url(str(response.request.url)) != _canonical_url(oauth_metadata_url):
                    raise CorosConnectionError(
                        "COROS SDK attempted unvetted authorization discovery"
                    )
                provider_self.context.oauth_metadata = sdk_metadata

        redirect_uri = callback.redirect_uri if callback else "http://127.0.0.1:1/callback"
        provider = VettedOAuthClientProvider(
            endpoint,
            self.OAuthClientMetadata(redirect_uris=[redirect_uri], scope=requested_scope),
            store,
            redirect_handler=redirect_handler
            or ((lambda url: _open_or_print(url, print_url)) if callback else None),
            callback_handler=callback_handler
            or (functools.partial(callback.callback, metadata.issuer) if callback else None),
            timeout=self.timeout_seconds,
        )
        (
            provider.context.oauth_metadata,
            provider.context.protected_resource_metadata,
            provider.context.auth_server_url,
        ) = sdk_metadata, protected, metadata.issuer
        allowed_requests = {
            endpoint,
            protected_metadata_url,
            oauth_metadata_url,
            metadata.token_endpoint,
        }
        if metadata.registration_endpoint and not require_bearer:
            allowed_requests.add(metadata.registration_endpoint)

        async def validate_request(request: Any) -> None:
            # Check before sending: response validation alone is too late to stop
            # an SDK discovery challenge from causing an arbitrary network request.
            url = str(request.url)
            if url not in allowed_requests:
                raise CorosConnectionError("COROS SDK attempted an unapproved request")
            bearer = request.headers.get("Authorization", "").startswith("Bearer ")
            if url != endpoint and bearer:
                raise CorosConnectionError("COROS bearer tokens cannot cross resource boundaries")
            if require_bearer and url == endpoint and not bearer:
                raise CorosAuthError("COROS requires stored bearer authorization")

        rejected = False
        failure = None
        tool_admitted = False

        def foreground(request):
            # A standalone SSE listener and session cleanup are best effort. A
            # resumed response to a POST (Last-Event-ID) is foreground work.
            return request.method == 'POST' or 'last-event-id' in request.headers

        def record_failure(request, exc, *, wake=False):
            nonlocal failure
            if foreground(request) and failure is None:
                failure = exc
                if wake and owner is not None:
                    # MCP 1.30 catches SSE iteration errors without completing the
                    # pending RPC. Wake this operation rather than waiting for timeout.
                    owner.cancel()

        async def admit_request(request):
            nonlocal tool_admitted
            check_cleanup(request)
            try:
                await validate_request(request)
            except CorosAuthError as exc:
                record_failure(request, exc, wake=True)
                raise
            before_send = None
            if (self.on_tool_admit is not None and not tool_admitted
                    and request.method == 'POST' and str(request.url) == endpoint
                    and json.loads(request.content).get('method') == 'tools/call'):
                before_send = self.on_tool_admit
            try:
                self.budget.admit(before_send)
            except (CorosBudgetStop, CorosFitQuotaExceeded, CorosCooldown) as exc:
                record_failure(request, exc, wake=True)
                raise
            if before_send is not None:
                tool_admitted = True

        async def check_response(response):
            nonlocal rejected
            request = response.request
            try:
                self.budget.check_status(response.status_code, response.headers)
                bound_response(response, self.budget,
                               lambda exc: record_failure(request, exc, wake=True))
            except CorosConnectionError as exc:
                record_failure(request, exc, wake=True)
                raise
            if not interactive and str(request.url) == endpoint:
                if require_bearer and response.status_code in (401, 403):
                    exc = CorosAuthError('COROS authorization was rejected')
                    record_failure(request, exc, wake=True)
                    raise exc
                if response.status_code == 403:
                    rejected = True
                    raise CorosAuthError('COROS authorization was rejected')
                if response.status_code == 401:
                    rejected = True  # SDK may still refresh and retry.
                elif 200 <= response.status_code < 300:
                    rejected = False

        if http_client is None:
            http_client = self.httpx.AsyncClient(
                auth=provider,
                follow_redirects=False,
                timeout=self.timeout_seconds,
                trust_env=False,
                transport=self.test_transport,
                headers={'Accept-Encoding': 'gzip, identity'},
                event_hooks={"request": [admit_request], "response": [check_response]},
            )
        else:
            http_client.auth = provider
            http_client.event_hooks.setdefault("request", []).append(admit_request)
            http_client.event_hooks.setdefault('response', []).append(check_response)
        try:
            if callback:
                callback.start()
            async with operation_timeout, http_client:
                async with self.streamable_http_client(endpoint, http_client=http_client) as (
                    read,
                    write,
                    _,
                ):
                    async with self.ClientSession(read, write) as session:
                        from pydantic import ValidationError as ModelValidationError

                        initialized = await session.initialize()
                        tools: list[dict[str, Any]] = []
                        cursor: str | None = None
                        for _ in range(_MAX_TOOL_PAGES):
                            try:
                                page = await session.list_tools(cursor=cursor)
                            except Exception as exc:
                                # The SDK validates the tool inventory before returning it.
                                if isinstance(exc, ModelValidationError) or (
                                    isinstance(exc, ExceptionGroup)
                                    and exc.split(ModelValidationError)[1] is None
                                ):
                                    raise CorosSchemaError(
                                        'COROS advertised an invalid tool inventory'
                                    ) from None
                                raise
                            tools.extend(item.model_dump(by_alias=True) for item in page.tools)
                            cursor = page.nextCursor
                            if not cursor:
                                result = None
                                if operation is not None:
                                    available = {
                                        item.get("name")
                                        for item in tools
                                        if isinstance(item, dict)
                                        and isinstance(item.get("name"), str)
                                    }
                                    if operation.tool_name not in available:
                                        raise CorosSchemaError(
                                            "COROS did not advertise the approved operation"
                                        )
                                    from jsonschema import validate
                                    from jsonschema.exceptions import SchemaError, ValidationError
                                    from referencing import Registry
                                    from referencing.exceptions import Unresolvable

                                    live_tool = next(
                                        t for t in tools if t.get("name") == operation.tool_name
                                    )
                                    try:
                                        # Registry() denies retrieval of unknown resources. Local
                                        # fragments still resolve against the advertised document.
                                        validate(operation.arguments, live_tool['inputSchema'],
                                                 registry=Registry())
                                    except (KeyError, SchemaError, ValidationError, Unresolvable):
                                        raise CorosSchemaError(
                                            'COROS live input schema requires review'
                                        ) from None
                                    response = await session.call_tool(
                                        operation.tool_name, operation.arguments
                                    )
                                    result = response.model_dump(by_alias=True, mode="json")
                                version = getattr(initialized.serverInfo, "version", None)
                                completed = ((tools, version) if operation is None
                                             else (tools, version, result))
                                operation_timeout.reschedule(
                                    asyncio.get_running_loop().time() + _CLEANUP_SECONDS,
                                )
                                return completed
                        raise CorosSchemaError("COROS returned too many tool pages")
        except (Exception, asyncio.CancelledError) as exc:
            if (completed is not None and isinstance(exc, TimeoutError)
                    and operation_timeout.expired()):
                # asyncio.timeout converted its own cancellation after the SDK
                # and client unwound; independent cancellation still propagates.
                return completed
            if completed is not None and isinstance(exc, asyncio.CancelledError):
                raise
            if self.budget.cooldown is not None:
                raise self.budget.cooldown from None
            if failure is not None:
                raise failure from None
            if rejected:
                raise CorosAuthError('COROS authorization was rejected') from None
            if isinstance(exc, ExceptionGroup) and exc.subgroup(CorosSchemaError) is not None:
                raise CorosSchemaError('COROS live input schema requires review') from None
            raise
        finally:
            if callback:
                await callback.close()


async def _open_or_print(url: str, print_url: bool) -> None:
    if print_url:
        print(url)
    elif not webbrowser.open(url):
        raise CorosConnectionError("could not open the COROS authorization page")


async def _discover_resource(sdk, endpoint, deadline):
    endpoint = _validate_endpoint(endpoint)
    async with asyncio.timeout_at(deadline):
        metadata = await sdk.discover(endpoint)
        if endpoint == DEFAULT_ENDPOINT and metadata.resource != endpoint:
            # Re-discover at the approved regional resource before using its tokens.
            endpoint = _validate_endpoint(metadata.resource)
            metadata = await sdk.discover(endpoint)
    return endpoint, _validate_metadata(endpoint, metadata)


async def _discover_async(
    data_dir: Path, *, interactive: bool, endpoint: str, print_url: bool, timeout_seconds: float,
    budget=None, verify_only: bool = False,
) -> dict[str, Any]:
    sdk = McpSdkProtocol(timeout_seconds=timeout_seconds, **(
        {} if budget is None else {'budget': budget}
    ))
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    endpoint, metadata = await _discover_resource(sdk, endpoint, deadline)
    store = PrivateConnectionStore(data_dir, metadata, sdk)
    tools, server_version = await sdk.run(
        endpoint, metadata, store, interactive=interactive, print_url=print_url,
        operation_deadline=deadline, **({'require_bearer': True} if verify_only else {}),
    )
    if not isinstance(tools, list):
        raise CorosConnectionError("COROS returned an invalid tool inventory")
    if verify_only:
        return {}
    _save_schemas(store, data_dir, tools, server_version)
    return {"provider": "coros", "endpoint": endpoint, "tools": _safe_inventory(tools)}


async def _invoke_operation_async(
    data_dir: Path, operation: McpOperation, *, endpoint: str, timeout_seconds: float,
    budget=None, test_transport=None, on_tool_admit=None,
) -> Any:
    sdk = McpSdkProtocol(timeout_seconds=timeout_seconds, budget=budget,
                         test_transport=test_transport, on_tool_admit=on_tool_admit)
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    endpoint, metadata = await _discover_resource(sdk, endpoint, deadline)
    store = PrivateConnectionStore(data_dir, metadata, sdk)
    _tools, _version, result = await sdk.run(
        endpoint, metadata, store, interactive=False, print_url=False, operation=operation,
        operation_deadline=deadline,
    )
    return result


def invoke_coros_operation(
    data_dir: Path,
    operation: McpOperation,
    *,
    endpoint: str = DEFAULT_ENDPOINT,
    timeout_seconds: float = _TIMEOUT_SECONDS,
    budget: CorosTransportBudget | None = None,
    test_transport=None,
    on_tool_admit=None,
) -> Any:
    """Synchronously invoke one application-approved MCP operation with stored OAuth.

    This function never starts interactive authorization and cannot execute a tool
    outside :class:`McpOperation`'s fixed read-only allowlist.
    """
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    budget = budget if budget is not None else CorosTransportBudget()
    try:
        return asyncio.run(_invoke_operation_async(
            data_dir, operation, endpoint=endpoint,
            timeout_seconds=timeout_seconds, budget=budget, test_transport=test_transport,
            on_tool_admit=on_tool_admit,
        ))
    except (CorosConnectionError, CorosFitQuotaExceeded):
        raise
    except TimeoutError:
        budget.check_time()
        raise CorosConnectionError("COROS connection timed out") from None
    except RuntimeError as exc:
        if "asyncio.run()" in str(exc):
            raise CorosConnectionError(
                "COROS operation cannot run inside an active event loop"
            ) from None
        raise CorosConnectionError("COROS operation could not be completed") from None
    except Exception:
        raise CorosConnectionError("COROS operation could not be completed") from None


def discover_coros(
    data_dir: Path,
    *,
    interactive: bool,
    endpoint: str = DEFAULT_ENDPOINT,
    print_url: bool = False,
    timeout_seconds: float = _TIMEOUT_SECONDS,
    budget: CorosTransportBudget | None = None,
    verify_only: bool = False,
) -> dict[str, Any]:
    """List MCP tools; verification requires bearer auth and does not cache schemas."""
    if verify_only and interactive:
        raise ValueError("COROS verification does not support interactive authorization")
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    budget = budget if budget is not None else CorosTransportBudget()
    try:
        return asyncio.run(_discover_async(
            data_dir, interactive=interactive, endpoint=endpoint,
            print_url=print_url, timeout_seconds=timeout_seconds, budget=budget,
            verify_only=verify_only,
        ))
    except CorosConnectionError:
        raise
    except TimeoutError:
        budget.check_time()
        raise CorosConnectionError("COROS connection timed out") from None
    except RuntimeError as exc:
        if "asyncio.run()" in str(exc):
            raise CorosConnectionError(
                "COROS discovery cannot run inside an active event loop"
            ) from None
        raise CorosConnectionError("COROS connection could not be completed") from None
    except Exception:
        raise CorosConnectionError("COROS connection could not be completed") from None
