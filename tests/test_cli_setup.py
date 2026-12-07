from coaching.authorization import AuthorizationResult
from coaching.cli import main


def test_explicit_configure_replaces_existing_credentials(tmp_path, monkeypatch):
    from coaching.config import configure_strava_credentials, read_toml

    config = tmp_path / "config.toml"
    secrets = tmp_path / "secrets.toml"
    configure_strava_credentials(
        "old-placeholder", "old-placeholder", config_path=config, secrets_path=secrets
    )
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(config))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    # Explicitly entered values must not be silently overridden by inherited env.
    monkeypatch.setenv("STRAVA_CLIENT_ID", "env-placeholder")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "env-placeholder")
    prompts = []

    answers = iter(["n", "new-client-id", "n"])

    def prompt(label):
        prompts.append(label)
        return next(answers)

    monkeypatch.setattr("builtins.input", prompt)
    monkeypatch.setattr("getpass.getpass", lambda label: "new-client-secret")
    captured = {}

    def authorize(**kwargs):
        captured.update(kwargs)
        return AuthorizationResult("strava", ("read", "activity:read_all"))

    monkeypatch.setattr("coaching.cli.authorize_strava", authorize)
    assert main(["--data-dir", str(tmp_path / "data"), "strava-authorize", "--configure"]) == 0
    assert len(prompts) == 3
    assert captured["client_id"] == "new-client-id"
    assert captured["client_secret"] == "new-client-secret"
    assert read_toml(config, secret=False)["strava"]["client_id"] == "new-client-id"
    assert read_toml(secrets, secret=True)["strava"]["client_secret"] == "new-client-secret"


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
