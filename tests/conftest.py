"""Keep offline tests away from real user configuration and credentials."""

import pytest


@pytest.fixture(autouse=True)
def isolated_user_configuration(tmp_path, monkeypatch):
    for name in ("STRAVA_CLIENT_ID", "STRAVA_CLIENT_SECRET", "COACHING_DATA_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(tmp_path / "user-config" / "config.toml"))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(tmp_path / "user-config" / "secrets.toml"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg-config"))
    monkeypatch.setenv("COACHING_DATA_DIR", str(tmp_path / "user-data"))
