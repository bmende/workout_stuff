"""Provider-neutral loopback OAuth state and atomic rotating token persistence."""

from __future__ import annotations

import json
import os
import secrets
import stat
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlparse


class OAuthError(ValueError):
    pass


@dataclass(frozen=True)
class OAuthState:
    value: str
    expires_at: datetime
    scopes: tuple[str, ...]
    verifier: str | None = None


class OAuthStateStore:
    def __init__(self, ttl: timedelta = timedelta(minutes=10)):
        self.ttl, self._pending, self._used = ttl, {}, set()

    def issue(
        self, scopes: list[str], verifier: str | None = None, now: datetime | None = None
    ) -> OAuthState:
        now = now or datetime.now(UTC)
        value = secrets.token_urlsafe(32)
        state = OAuthState(value, now + self.ttl, tuple(sorted(scopes)), verifier)
        self._pending[value] = state
        return state

    def validate_callback(
        self, callback_url: str, required_scopes: set[str], now: datetime | None = None
    ) -> dict[str, str]:
        now = now or datetime.now(UTC)
        query = parse_qs(urlparse(callback_url).query)
        if query.get("error"):
            raise OAuthError("provider denied authorization")
        value = query.get("state", [None])[0]
        if not value or value in self._used or value not in self._pending:
            raise OAuthError("missing, mismatched, or replayed OAuth state")
        state = self._pending.pop(value)
        self._used.add(value)
        if now > state.expires_at:
            raise OAuthError("expired OAuth state")
        granted = set((query.get("scope", [""])[0]).replace(",", " ").split())
        if not required_scopes.issubset(granted):
            raise OAuthError("required OAuth scopes were not granted")
        code = query.get("code", [None])[0]
        if not code:
            raise OAuthError("authorization callback has no code")
        return {"code": code, "state": value, "scope": " ".join(sorted(granted))}


class TokenStore:
    """Atomic owner-only JSON token persistence. Never log return values.

    Callers performing multiple related writes should hold the shared
    ``coaching.locks.exclusive_lock`` around the sequence.
    """

    _FILE_MODE = 0o600
    _DIRECTORY_MODE = 0o700

    def __init__(self, path: Path):
        self.path = path

    @staticmethod
    def _validate_file(path: Path) -> None:
        try:
            info = path.lstat()
        except FileNotFoundError:
            raise
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise PermissionError(f"insecure token file: {path}")

    def _validate_parent(self) -> None:
        try:
            info = self.path.parent.lstat()
        except FileNotFoundError:
            return
        if (
            stat.S_ISLNK(info.st_mode)
            or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise PermissionError(f"insecure token directory: {self.path.parent}")

    def save(self, provider: str, token: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=self._DIRECTORY_MODE)
        self._validate_parent()
        if os.path.lexists(self.path):
            self._validate_file(self.path)
        old = self.load_all()
        old[provider] = token
        temporary_name: str | None = None
        try:
            fd, temporary_name = tempfile.mkstemp(
                prefix=f".{self.path.name}.", dir=self.path.parent, text=True
            )
            os.fchmod(fd, self._FILE_MODE)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(old, handle, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self.path)
            temporary_name = None
            directory_fd = os.open(self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            if temporary_name is not None:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass

    def load_all(self) -> dict:
        try:
            self._validate_parent()
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | os.O_NONBLOCK
            fd = os.open(self.path, flags)
        except FileNotFoundError:
            return {}
        except OSError as exc:
            if exc.errno == getattr(os, "ELOOP", 40):
                raise PermissionError(f"insecure token file: {self.path}") from exc
            raise
        try:
            info = os.fstat(fd)
            uid = os.getuid()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != uid or info.st_mode & 0o077:
                raise PermissionError(f"insecure token file: {self.path}")
            with os.fdopen(fd, encoding="utf-8") as handle:
                fd = None
                value = json.load(handle)
        except PermissionError:
            raise
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("token file is unreadable or corrupt") from exc
        finally:
            if fd is not None:
                os.close(fd)
        if not isinstance(value, dict):
            raise ValueError("token file is unreadable or corrupt")
        return value

    def get(self, provider: str) -> dict | None:
        return self.load_all().get(provider)
