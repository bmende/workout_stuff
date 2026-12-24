"""COROS command wiring never accesses a real provider."""

import sys
import types

# Load the parser dependency before either test replaces coros_connection.
from coaching import coros_maintenance_cli  # noqa: F401
from coaching.cli import main


def test_coros_cli_explicit_authorization(tmp_path, monkeypatch, capsys):
    calls = []
    module = types.ModuleType("coaching.coros_connection")
    module.CorosConnectionError = RuntimeError

    def discover(data_dir, **kwargs):
        calls.append((data_dir, kwargs))
        return {"provider": "coros", "tools": []}

    module.discover_coros = discover
    monkeypatch.setitem(sys.modules, "coaching.coros_connection", module)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(tmp_path / "absent.toml"))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(tmp_path / "absent-secret.toml"))
    data = tmp_path / "data"
    assert main(["--data-dir", str(data), "coros-tools"]) == 0
    assert calls[-1][1]["interactive"] is False
    assert main(["--data-dir", str(data), "coros-authorize", "--print-url"]) == 0
    assert calls[-1][1]["interactive"] is True
    assert calls[-1][1]["print_url"] is True
    assert "coros" in capsys.readouterr().out


def test_coros_cli_safe_failure(tmp_path, monkeypatch, capsys):
    module = types.ModuleType("coaching.coros_connection")
    module.CorosConnectionError = RuntimeError

    def discover(*args, **kwargs):
        raise RuntimeError("authorization required; run coros-authorize")

    module.discover_coros = discover
    monkeypatch.setitem(sys.modules, "coaching.coros_connection", module)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(tmp_path / "absent.toml"))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(tmp_path / "absent-secret.toml"))
    assert main(["--data-dir", str(tmp_path / "data"), "coros-tools"]) == 1
    assert "authorization required" in capsys.readouterr().err
