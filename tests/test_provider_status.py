"""Status reports local authorization presence, never live connectivity."""

import json
import os
import socket
from dataclasses import replace

import pytest

from coaching.cli import main
from coaching.config import Settings
from coaching.oauth import TokenStore


def status(tmp_path, capsys):
    assert main(["--data-dir", str(tmp_path / "data"), "status"]) == 0
    return json.loads(capsys.readouterr().out)["providers"]


def test_status_absent_and_no_network(tmp_path, monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        pytest.fail("status attempted network access")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    result = status(tmp_path, capsys)
    assert result["strava"]["application_configured"] is False
    for provider in result.values():
        assert provider["stored_authorization"] == "absent"
        assert provider["live_connection"] == "not_checked"


def test_status_present_expired_tokens_and_redaction(tmp_path, monkeypatch, capsys):
    settings = replace(Settings.from_environment(), data_dir=tmp_path / "data")
    settings.initialize()
    TokenStore(settings.token_path).save(
        "strava",
        {
            "access_token": "synthetic-secret-access",
            "expires_at": 1,
        },
    )
    TokenStore(settings.data_dir / "tokens/coros-mcp.json").save(
        "coros_mcp_connection",
        {
            "resource": "https://mcp.coros.com/mcp",
            "issuer": "synthetic",
            "token": {"access_token": "synthetic-coros-secret", "expires_at": 1},
        },
    )
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic-client")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic-secret")
    result = status(tmp_path, capsys)
    assert result["coros"]["stored_authorization"] == "present"
    assert result["strava"]["stored_authorization"] == "present"
    assert result["strava"]["application_configured"] is True
    encoded = json.dumps(result)
    assert "synthetic" not in encoded
    assert all(p["live_connection"] == "not_checked" for p in result.values())


@pytest.mark.parametrize(
    "kind",
    ["corrupt", "permissions", "symlink", "fifo", "registration_only", "null_entry", "null_token"],
)
def test_status_unreadable_or_registration_only(tmp_path, capsys, kind):
    settings = replace(Settings.from_environment(), data_dir=tmp_path / "data")
    settings.initialize()
    path = settings.data_dir / "tokens/coros-mcp.json"
    if kind == "fifo":
        os.mkfifo(path)
    elif kind == "symlink":
        path.symlink_to(tmp_path / "missing")
    elif kind in {"null_entry", "null_token"}:
        path.write_text(
            json.dumps({"coros_mcp_connection": None if kind == "null_entry" else {"token": None}})
        )
        path.chmod(0o600)
    else:
        path.write_text(
            "not json"
            if kind == "corrupt"
            else json.dumps(
                {
                    "coros_mcp_connection": {"client": {"client_id": "synthetic"}},
                }
            )
        )
        path.chmod(0o644 if kind == "permissions" else 0o600)
    result = status(tmp_path, capsys)
    assert result["coros"]["stored_authorization"] == (
        "absent" if kind == "registration_only" else "unreadable"
    )
    assert result["coros"]["live_connection"] == "not_checked"
