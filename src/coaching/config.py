"""Configuration and owner-only private path handling."""

from __future__ import annotations

import os
import stat
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

DEFAULT_TIMEZONE = "America/New_York"


class ConfigurationError(ValueError):
    """Raised when configuration is unsafe or invalid."""


def default_config_dir() -> Path:
    """Return the XDG-style per-user configuration directory without creating it."""
    base = Path(os.environ.get("XDG_CONFIG_HOME", "~/.config")).expanduser()
    return base / "running-coach"


def read_toml(path: Path, *, secret: bool) -> dict[str, Any]:
    """Read an optional user config file; secrets must already be owner-only."""
    if not path.exists():
        return {}
    if not path.is_file():
        raise ConfigurationError(f"configuration path is not a file: {path}")
    if secret and stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise ConfigurationError(f"secret configuration has unsafe permissions: {path}")
    try:
        with path.open("rb") as handle:
            content = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ConfigurationError(f"cannot read configuration: {path}") from exc
    if not isinstance(content, dict):
        raise ConfigurationError(f"configuration root must be a table: {path}")
    return content


def _toml_scalar(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    raise ConfigurationError(f"unsupported configuration value type: {type(value).__name__}")


def serialize_toml(content: dict[str, Any]) -> str:
    """Serialize the small scalar/table shape supported by local app configuration."""
    lines: list[str] = []
    scalars = {key: value for key, value in content.items() if not isinstance(value, dict)}
    for key, value in sorted(scalars.items()):
        lines.append(f"{key} = {_toml_scalar(value)}")
    if scalars and any(isinstance(value, dict) for value in content.values()):
        lines.append("")
    for table, values in sorted(content.items()):
        if not isinstance(values, dict):
            continue
        if not all(not isinstance(value, dict) for value in values.values()):
            raise ConfigurationError(
                "nested configuration tables are not supported by the setup wizard"
            )
        lines.append(f"[{table}]")
        lines.extend(f"{key} = {_toml_scalar(value)}" for key, value in sorted(values.items()))
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def write_toml(path: Path, content: dict[str, Any], *, secret: bool) -> None:
    """Atomically persist supported TOML content with secure secret permissions."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.parent.chmod(0o700)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600 if secret else 0o644)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(serialize_toml(content))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        path.chmod(0o600 if secret else 0o644)
    finally:
        temporary.unlink(missing_ok=True)


def configure_strava_credentials(
    client_id: str,
    client_secret: str,
    *,
    config_path: Path | None = None,
    secrets_path: Path | None = None,
) -> None:
    """Persist initial application credentials, never OAuth tokens, outside the project."""
    config_dir = default_config_dir()
    config_path = config_path or config_dir / "config.toml"
    secrets_path = secrets_path or config_dir / "secrets.toml"
    if not client_id.strip() or not client_secret.strip():
        raise ConfigurationError("Strava client ID and client secret are required")
    config = read_toml(config_path, secret=False)
    secrets = read_toml(secrets_path, secret=True)
    config_strava = dict(config.get("strava", {}))
    secret_strava = dict(secrets.get("strava", {}))
    config_strava["client_id"] = client_id.strip()
    secret_strava["client_secret"] = client_secret.strip()
    config["strava"] = config_strava
    secrets["strava"] = secret_strava
    write_toml(config_path, config, secret=False)
    write_toml(secrets_path, secrets, secret=True)


def ensure_owner_only(path: Path, *, directory: bool = False) -> Path:
    """Create path if needed and require no group/world permissions."""
    path = path.expanduser()
    if directory:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
    else:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not path.exists():
            path.touch(mode=0o600)
    try:
        path.chmod(0o700 if directory else 0o600)
    except OSError as exc:
        raise ConfigurationError(f"cannot secure private path {path}") from exc
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise ConfigurationError(f"private path has unsafe permissions: {path}")
    return path


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    timezone: ZoneInfo
    strava_client_id: str | None = None
    strava_client_secret: str | None = None
    coros_allowed_hosts: tuple[str, ...] = ("mcp.coros.com",)

    @classmethod
    def from_environment(cls, *, load_provider_credentials: bool = True) -> Settings:
        config_dir = default_config_dir()
        config_path = Path(
            os.environ.get("COACHING_CONFIG_PATH", config_dir / "config.toml")
        ).expanduser()
        config = read_toml(config_path, secret=False)
        data_config = config.get("data", {})
        display_config = config.get("display", {})
        client_id = client_secret = None
        if load_provider_credentials:
            secrets_path = Path(
                os.environ.get("COACHING_SECRETS_PATH", config_dir / "secrets.toml")
            ).expanduser()
            secrets = read_toml(secrets_path, secret=True)
            client_id = os.environ.get(
                "STRAVA_CLIENT_ID", config.get("strava", {}).get("client_id"),
            )
            client_secret = os.environ.get(
                "STRAVA_CLIENT_SECRET", secrets.get("strava", {}).get("client_secret")
            )
        data_dir = Path(
            os.environ.get(
                "COACHING_DATA_DIR", data_config.get("directory", "~/.local/share/running-coach")
            )
        )
        timezone_name = os.environ.get(
            "COACHING_TIMEZONE", display_config.get("timezone", DEFAULT_TIMEZONE)
        )
        try:
            timezone = ZoneInfo(timezone_name)
        except Exception as exc:
            raise ConfigurationError(f"invalid timezone {timezone_name!r}") from exc
        return cls(
            data_dir=data_dir.expanduser(),
            timezone=timezone,
            strava_client_id=client_id,
            strava_client_secret=client_secret,
        )

    def initialize(self) -> Settings:
        ensure_owner_only(self.data_dir, directory=True)
        for name in ("raw", "tokens", "reports", "tmp"):
            ensure_owner_only(self.data_dir / name, directory=True)
        return self

    @property
    def database_path(self) -> Path:
        return self.data_dir / "coaching.sqlite3"

    @property
    def token_path(self) -> Path:
        return self.data_dir / "tokens" / "providers.json"
