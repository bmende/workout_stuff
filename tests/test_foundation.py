import subprocess
from pathlib import Path

import pytest

from coaching.config import ConfigurationError, Settings, configure_strava_credentials, read_toml
from coaching.privacy import tracked_private_artifacts
from coaching.storage import Store


def test_private_paths_and_scaffold(tmp_path, monkeypatch):
    monkeypatch.setenv("COACHING_DATA_DIR", str(tmp_path / "private"))
    settings = Settings.from_environment().initialize()
    store = Store(settings.database_path)
    store.migrate()
    assert settings.database_path.exists()
    assert settings.database_path.stat().st_mode & 0o077 == 0
    assert (settings.data_dir / "raw").stat().st_mode & 0o077 == 0


def test_repository_private_artifacts_untracked(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "safe.py").write_text("x = 1\n")
    assert tracked_private_artifacts(str(tmp_path)) == []
    (tmp_path / "personal-coach-context.md").write_text("private")
    assert tracked_private_artifacts(str(tmp_path)) == ["personal-coach-context.md"]


def test_owner_only_config_and_secret_files(tmp_path, monkeypatch):
    monkeypatch.delenv("COACHING_DATA_DIR", raising=False)
    config = tmp_path / "config.toml"
    secrets = tmp_path / "secrets.toml"
    config.write_text(
        '[data]\ndirectory = "~/configured-data"\n[strava]\nclient_id = "from-file"\n'
    )
    secrets.write_text('[strava]\nclient_secret = "private"\n')
    secrets.chmod(0o600)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(config))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    monkeypatch.setenv("STRAVA_CLIENT_ID", "from-env")
    settings = Settings.from_environment()
    assert settings.strava_client_id == "from-env"
    assert settings.strava_client_secret == "private"
    assert settings.data_dir == Path("~/configured-data").expanduser()

    secrets.chmod(0o644)
    with pytest.raises(ConfigurationError, match="unsafe permissions"):
        Settings.from_environment()


def test_credential_setup_preserves_unrelated_config_and_secures_secret(tmp_path):
    config = tmp_path / "config.toml"
    secrets = tmp_path / "secrets.toml"
    config.write_text('[data]\ndirectory = "/private/data"\n\n[display]\ntimezone = "UTC"\n')
    secrets.write_text('[other]\nvalue = "kept"\n')
    secrets.chmod(0o600)

    configure_strava_credentials(
        "client-id", "client-secret", config_path=config, secrets_path=secrets
    )

    assert read_toml(config, secret=False) == {
        "data": {"directory": "/private/data"},
        "display": {"timezone": "UTC"},
        "strava": {"client_id": "client-id"},
    }
    assert read_toml(secrets, secret=True) == {
        "other": {"value": "kept"},
        "strava": {"client_secret": "client-secret"},
    }
    assert secrets.stat().st_mode & 0o077 == 0


def test_source_upsert_is_idempotent(tmp_path):
    store = Store(tmp_path / "db.sqlite3")
    store.migrate()
    first = store.upsert_source("strava", "1", {"name": "one"})
    second = store.upsert_source("strava", "1", {"name": "changed"})
    assert first == second
