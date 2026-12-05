"""Provider-neutral loopback OAuth state and atomic rotating token persistence."""

from __future__ import annotations

import json
import os
import secrets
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
    """Atomic owner-only JSON token persistence. Never log return values."""

    def __init__(self, path: Path):
        self.path = path

    def save(self, provider: str, token: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        old = self.load_all()
        old[provider] = token
        temporary = self.path.with_suffix(".tmp")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(old, f, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, self.path)
        self.path.chmod(0o600)

    def load_all(self) -> dict:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def get(self, provider: str) -> dict | None:
        return self.load_all().get(provider)
