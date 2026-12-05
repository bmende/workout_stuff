from coaching.authorization import AuthorizationResult
from coaching.cli import main


def test_strava_authorize_configure_prompts_and_calls_authorizer(tmp_path, monkeypatch):
    config = tmp_path / "config.toml"
    secrets = tmp_path / "secrets.toml"
    data = tmp_path / "data"
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(config))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    monkeypatch.setattr("builtins.input", lambda prompt: "client-id")
    monkeypatch.setattr("getpass.getpass", lambda prompt: "client-secret")
    captured = {}

    def fake_authorize(**kwargs):
        captured.update(kwargs)
        return AuthorizationResult("strava", ("activity:read_all", "read"))

    monkeypatch.setattr("coaching.cli.authorize_strava", fake_authorize)
    assert main(["--data-dir", str(data), "strava-authorize", "--configure"]) == 0
    assert captured["client_id"] == "client-id"
    assert captured["client_secret"] == "client-secret"
    assert secrets.stat().st_mode & 0o077 == 0
    assert "client-secret" in secrets.read_text()
