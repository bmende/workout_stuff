"""Interactive, loopback OAuth authorization primitives.

No provider request occurs until the caller explicitly starts an authorization flow.
"""

from __future__ import annotations

import base64
import hashlib
import secrets
import threading
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode, urlparse

import httpx

from .oauth import OAuthError, OAuthStateStore, TokenStore

STRAVA_AUTHORIZE_URL = "https://www.strava.com/oauth/authorize"
STRAVA_TOKEN_URL = "https://www.strava.com/oauth/token"
STRAVA_SCOPES = ("read", "activity:read_all")


class AuthorizationError(RuntimeError):
    """Raised for safe, user-facing authorization failures."""


@dataclass(frozen=True)
class AuthorizationResult:
    provider: str
    granted_scopes: tuple[str, ...]


def pkce_verifier() -> str:
    return secrets.token_urlsafe(48)


def pkce_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


class LoopbackCallback:
    """One-shot localhost OAuth listener. Callback query parameters are never logged."""

    def __init__(self, timeout_seconds: float = 300):
        self.timeout_seconds = timeout_seconds
        self._callback: str | None = None
        self._received = threading.Event()
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 - HTTP handler convention
                if urlparse(self.path).path != "/callback":
                    self.send_response(404)
                    self.end_headers()
                    return
                parent._callback = f"http://127.0.0.1:{self.server.server_port}{self.path}"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"Authorization received. You may close this browser tab.")
                parent._received.set()

            def log_message(self, format, *args):  # noqa: A002
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def redirect_uri(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}/callback"

    def __enter__(self):
        self._thread.start()
        return self

    def wait(self) -> str:
        if not self._received.wait(self.timeout_seconds):
            raise AuthorizationError("authorization timed out waiting for localhost callback")
        if self._callback is None:
            raise AuthorizationError("authorization callback was not received")
        return self._callback

    def __exit__(self, exc_type, exc, traceback):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


def strava_authorization_url(client_id: str, redirect_uri: str, state: str) -> str:
    query = urlencode(
        {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "approval_prompt": "auto",
            "scope": ",".join(STRAVA_SCOPES),
            "state": state,
        }
    )
    return f"{STRAVA_AUTHORIZE_URL}?{query}"


def authorize_strava(
    *,
    client_id: str,
    client_secret: str,
    tokens: TokenStore,
    callback_factory: Callable[[], LoopbackCallback] = LoopbackCallback,
    open_browser: Callable[[str], bool] = webbrowser.open,
    http: httpx.Client | None = None,
) -> AuthorizationResult:
    """Run one explicit browser-consent flow and atomically save returned token state."""
    state_store = OAuthStateStore()
    state = state_store.issue(list(STRAVA_SCOPES))
    http = http or httpx.Client(timeout=20)
    with callback_factory() as callback:
        url = strava_authorization_url(client_id, callback.redirect_uri, state.value)
        opened = open_browser(url)
        if not opened:
            print(url)
        callback_url = callback.wait()
        try:
            received = state_store.validate_callback(callback_url, set(STRAVA_SCOPES))
        except OAuthError as exc:
            raise AuthorizationError(str(exc)) from exc
        try:
            response = http.post(
                STRAVA_TOKEN_URL,
                data={
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "code": received["code"],
                    "grant_type": "authorization_code",
                },
            )
        except httpx.HTTPError as exc:
            raise AuthorizationError(
                "Strava authorization code exchange could not be reached"
            ) from exc
    if response.status_code >= 400:
        raise AuthorizationError("Strava authorization code exchange failed")
    try:
        token = response.json()
    except ValueError as exc:
        raise AuthorizationError("Strava token exchange returned an invalid response") from exc
    if (
        not isinstance(token, dict)
        or not token.get("access_token")
        or not token.get("refresh_token")
    ):
        raise AuthorizationError("Strava token exchange returned incomplete credentials")
    token["granted_scopes"] = received["scope"].split()
    tokens.save("strava", token)
    return AuthorizationResult("strava", tuple(token["granted_scopes"]))
