"""Explicit status checks exercise the real clients over mock transports only."""

import json
import socket
import time
from contextlib import closing
from datetime import UTC, datetime
from sqlite3 import connect

import httpx
import pytest

from coaching import coros_connection
from coaching.cli import main
from coaching.locks import ProcessLocked, exclusive_lock
from coaching.oauth import TokenStore


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("status attempted real network access")

    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(coros_connection.webbrowser, "open", forbidden)


def run_status(tmp_path, capsys, *args, code=0):
    assert main(["--data-dir", str(tmp_path / "data"), "status", *args]) == code
    captured = capsys.readouterr()
    assert not captured.err
    assert "synthetic-" not in captured.out
    providers = json.loads(captured.out)["providers"]
    for entry in providers.values():
        if check := entry.get("live_connection"):
            assert set(check) == {"status", "reason", "checked_at"}
            assert datetime.fromisoformat(check["checked_at"]).utcoffset() == UTC.utcoffset(None)
    return providers


def seed_strava(tmp_path, monkeypatch, *, expires_at):
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic-client")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic-secret")
    store = TokenStore(tmp_path / "data" / "tokens" / "providers.json")
    store.save("strava", {
        "access_token": "synthetic-access", "refresh_token": "synthetic-refresh",
        "expires_at": expires_at,
    })
    store.save("unrelated", {"preserve": True})
    return store


def mock_strava(monkeypatch, respond):
    real_client = httpx.Client
    monkeypatch.setattr(httpx, "Client", type("MockClient", (real_client,), {
        "__init__": lambda self, **kwargs: real_client.__init__(
            self, transport=httpx.MockTransport(respond), **kwargs,
        ),
    }))


def test_offline_status_does_not_create_data_dir(tmp_path, capsys):
    providers = run_status(tmp_path, capsys)
    assert not (tmp_path / "data").exists()
    assert all("live_connection" not in entry for entry in providers.values())


def test_verify_without_prerequisites_does_not_create_data_dir(tmp_path, monkeypatch, capsys):
    providers = run_status(tmp_path, capsys, "--verify", code=1)
    assert providers["strava"]["live_connection"]["reason"] == "application_not_configured"
    assert providers["coros"]["live_connection"]["reason"] == "authorization_absent"
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic-client")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic-secret")
    providers = run_status(tmp_path, capsys, "--verify", "--provider", "strava", code=1)
    assert providers["strava"]["live_connection"]["reason"] == "authorization_absent"
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("args", [("--provider", "strava"), ("--verify", "--provider", "other")])
def test_status_rejects_invalid_selection(tmp_path, args):
    with pytest.raises(SystemExit, match="2"):
        main(["--data-dir", str(tmp_path / "data"), "status", *args])
    assert not (tmp_path / "data").exists()


def test_status_redacts_invalid_local_configuration(tmp_path, monkeypatch, capsys):
    config = tmp_path / "synthetic-private-config.toml"
    config.write_text("synthetic-invalid-content")
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(config))
    assert main(["--data-dir", str(tmp_path / "data"), "status", "--verify"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "Status failed: local configuration unavailable\n"


def test_strava_verification_rotates_under_writer_lock(tmp_path, monkeypatch, capsys):
    tokens = seed_strava(tmp_path, monkeypatch, expires_at=1)
    requests = []
    database = tmp_path / "data" / "coaching.sqlite3"
    with closing(connect(database)) as connection, connection:
        connection.execute("CREATE TABLE sentinel (value INTEGER)")
        connection.execute("INSERT INTO sentinel VALUES (42)")
    database_snapshot = database.read_bytes()

    def respond(request):
        requests.append(request.method)
        with pytest.raises(ProcessLocked):
            with exclusive_lock(tmp_path / "data" / ".writer.lock"):
                pytest.fail("provider request was not protected by the shared writer lock")
        if request.method == "POST":
            assert str(request.url) == "https://www.strava.com/oauth/token"
            return httpx.Response(200, json={
                "access_token": "synthetic-rotated-access",
                "refresh_token": "synthetic-rotated-refresh",
                "expires_at": int(time.time()) + 3600,
            })
        assert request.url.host == "www.strava.com"
        assert request.url.path == "/api/v3/athlete/activities"
        assert request.url.params["per_page"] == request.url.params["page"] == "1"
        assert request.headers["Authorization"] == "Bearer synthetic-rotated-access"
        assert tokens.get("strava")["refresh_token"] == "synthetic-rotated-refresh"
        return httpx.Response(200, json=[{"id": 12345, "name": "synthetic-private-name"}])

    mock_strava(monkeypatch, respond)
    providers = run_status(tmp_path, capsys, "--verify", "--provider", "strava")
    assert requests == ["POST", "GET"]
    assert providers["strava"]["live_connection"]["status"] == "success"
    assert providers["strava"]["live_connection"]["reason"] == "activity_list_read"
    assert "live_connection" not in providers["coros"]
    assert tokens.get("unrelated") == {"preserve": True}
    assert database.read_bytes() == database_snapshot


@pytest.mark.parametrize(("status_code", "payload", "reason"), [
    (401, {"secret": "synthetic-provider-error"}, "authorization_rejected"),
    (429, {"secret": "synthetic-provider-error"}, "rate_limited"),
    (200, {"secret": "synthetic-provider-payload"}, "invalid_response"),
])
def test_strava_verification_failures(tmp_path, monkeypatch, capsys, status_code, payload, reason):
    tokens = seed_strava(tmp_path, monkeypatch, expires_at=int(time.time()) + 3600)
    snapshot = tokens.path.read_bytes()
    mock_strava(monkeypatch, lambda _: httpx.Response(status_code, json=payload))
    providers = run_status(tmp_path, capsys, "--verify", "--provider", "strava", code=1)
    assert providers["strava"]["live_connection"]["status"] == "failure"
    assert providers["strava"]["live_connection"]["reason"] == reason
    assert tokens.path.read_bytes() == snapshot


def test_verify_lock_unavailable_and_offline_status_does_not_lock(tmp_path, monkeypatch, capsys):
    seed_strava(tmp_path, monkeypatch, expires_at=1)
    with exclusive_lock(tmp_path / "data" / ".writer.lock"):
        run_status(tmp_path, capsys)
        providers = run_status(tmp_path, capsys, "--verify", "--provider", "strava", code=1)
    assert providers["strava"]["live_connection"]["reason"] == "writer_lock_unavailable"


@pytest.mark.parametrize(
    "mode", ["fresh", "refresh_replace", "refresh_omit", "no_bearer", "rejected"],
)
def test_coros_verification_uses_only_authenticated_tools_list(tmp_path, monkeypatch, capsys, mode):
    refreshing = mode in {"refresh_replace", "refresh_omit"}
    data_dir = tmp_path / "data"
    endpoint = coros_connection.DEFAULT_ENDPOINT
    issuer = "https://auth.coros.com"
    resource_metadata = "https://mcp.coros.com/.well-known/oauth-protected-resource/mcp"
    oauth_metadata = issuer + "/.well-known/oauth-authorization-server"
    store = TokenStore(data_dir / "tokens" / "coros-mcp.json")
    state = {
        "resource": endpoint, "issuer": issuer,
        "token": {
            "access_token": "synthetic-coros", "token_type": "Bearer",
            "expires_at": 1 if refreshing or mode == "no_bearer" else int(time.time()) + 3600,
        },
        "client": {"client_id": "synthetic-coros-client", "issuer": issuer,
                   "redirect_uris": ["http://127.0.0.1:1/callback"]},
    }
    if refreshing:
        state["token"]["refresh_token"] = "synthetic-refresh"
    store.save("coros_mcp_connection", state)
    snapshot = store.path.read_bytes()
    methods = []

    def respond(request):
        with pytest.raises(ProcessLocked):
            with exclusive_lock(data_dir / ".writer.lock"):
                pytest.fail("COROS verification was not protected by the shared writer lock")
        url = str(request.url)
        if url == endpoint and request.method == "GET":
            return httpx.Response(401, headers={
                "WWW-Authenticate": f'Bearer resource_metadata="{resource_metadata}"',
            })
        if url == resource_metadata:
            return httpx.Response(200, json={
                "resource": endpoint, "authorization_servers": [issuer],
                "scopes_supported": ["mcp"],
            })
        if url == oauth_metadata:
            return httpx.Response(200, json={
                "issuer": issuer, "authorization_endpoint": issuer + "/authorize",
                "token_endpoint": issuer + "/token", "registration_endpoint": issuer + "/register",
            })
        if url == issuer + "/token":
            assert refreshing and request.method == "POST"
            methods.append("refresh")
            token = {
                "access_token": "synthetic-rotated", "token_type": "Bearer", "expires_in": 3600,
            }
            if mode == "refresh_replace":
                token["refresh_token"] = "synthetic-rotated-refresh"
            return httpx.Response(200, json=token)
        assert url == endpoint and request.method == "POST"
        assert request.headers["Authorization"] == (
            "Bearer synthetic-rotated" if refreshing else "Bearer synthetic-coros"
        )
        message = json.loads(request.content)
        method = message["method"]
        methods.append(method)
        if mode == "rejected":
            return httpx.Response(401, json={"error": "synthetic-private-error"})
        if method == "initialize":
            result = {"protocolVersion": message["params"]["protocolVersion"], "capabilities": {},
                      "serverInfo": {"name": "synthetic-server", "version": "1"}}
        elif method == "notifications/initialized":
            return httpx.Response(202)
        else:
            assert method == "tools/list"
            result = {"tools": [{"name": "synthetic-tool", "inputSchema": {"type": "object"}}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    original = coros_connection.McpSdkProtocol
    monkeypatch.setattr(coros_connection, "McpSdkProtocol", lambda **kw: original(
        test_transport=httpx.MockTransport(respond), **kw,
    ))
    succeeded = mode == "fresh" or refreshing
    providers = run_status(
        tmp_path, capsys, "--verify", "--provider", "coros", code=int(not succeeded),
    )
    assert providers["coros"]["live_connection"]["reason"] == (
        "authenticated_tools_list" if succeeded else "authorization_rejected"
    )
    assert "live_connection" not in providers["strava"]
    if refreshing:
        assert methods == ["refresh", "initialize", "notifications/initialized", "tools/list"]
        rotated = store.get("coros_mcp_connection")["token"]
        assert rotated["access_token"] == "synthetic-rotated"
        assert rotated["refresh_token"] == (
            "synthetic-rotated-refresh" if mode == "refresh_replace" else "synthetic-refresh"
        )
    else:
        assert methods == {
            "fresh": ["initialize", "notifications/initialized", "tools/list"],
            "no_bearer": [], "rejected": ["initialize"],
        }[mode]
        assert store.path.read_bytes() == snapshot
    assert not (data_dir / "coaching.sqlite3").exists()
    assert not (data_dir / "raw").exists()
