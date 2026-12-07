import pytest

from coaching.authorization import AuthorizationResult
from coaching.cli import main
from coaching.config import configure_strava_credentials


@pytest.mark.parametrize(
    ("answers", "expected_id", "expected_secret"),
    [
        (["", ""], "12345", "saved-secret"),
        (["yes", "n"], "12345", "replacement-secret"),
        (["n", "67890", "y"], "67890", "saved-secret"),
        (["invalid", "Y", "YES"], "12345", "saved-secret"),
    ],
)
def test_configure_keeps_or_changes_individual_credentials(
    tmp_path, monkeypatch, capsys, answers, expected_id, expected_secret
):
    config = tmp_path / "config.toml"
    secrets = tmp_path / "secrets.toml"
    configure_strava_credentials("12345", "saved-secret", config_path=config, secrets_path=secrets)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(config))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    responses = iter(answers)
    monkeypatch.setattr("builtins.input", lambda prompt: next(responses))
    secret_prompts = []

    def secret_prompt(prompt):
        secret_prompts.append(prompt)
        return "replacement-secret"

    monkeypatch.setattr("getpass.getpass", secret_prompt)
    captured = {}

    def authorize(**kwargs):
        captured.update(kwargs)
        return AuthorizationResult("strava", ("read", "activity:read_all"))

    monkeypatch.setattr("coaching.cli.authorize_strava", authorize)
    assert main(["--data-dir", str(tmp_path / "data"), "strava-authorize", "--configure"]) == 0
    assert captured["client_id"] == expected_id
    assert captured["client_secret"] == expected_secret
    assert bool(secret_prompts) == (expected_secret == "replacement-secret")
    output = capsys.readouterr()
    assert "12345" in output.out
    assert "saved-secret" not in output.out + output.err
    assert "replacement-secret" not in output.out + output.err
