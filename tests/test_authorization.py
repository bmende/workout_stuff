from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from coaching.authorization import AuthorizationError, AuthorizationResult, authorize_strava
from coaching.oauth import TokenStore


class FakeCallback:
    def __init__(self):
        self.redirect_uri = "http://127.0.0.1:45678/callback"
        self.callback_url = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def wait(self):
        return self.callback_url


class FakeHttp:
    def post(self, url, data):
        assert url == "https://www.strava.com/oauth/token"
        assert data["grant_type"] == "authorization_code"
        assert data["code"] == "safe-code"
        return httpx.Response(
            200,
            json={
                "access_token": "access",
                "refresh_token": "refresh",
                "expires_at": 2_000_000_000,
            },
        )


def test_strava_authorization_persists_tokens_without_browser(tmp_path):
    callback = FakeCallback()
    opened = []

    def factory():
        return callback

    def browser(url):
        opened.append(url)
        state = parse_qs(urlparse(url).query)["state"][0]
        callback.callback_url = f"http://127.0.0.1:45678/callback?code=safe-code&state={state}&scope=read,activity:read_all"
        return True

    result = authorize_strava(
        client_id="client",
        client_secret="secret",
        tokens=TokenStore(tmp_path / "providers.json"),
        callback_factory=factory,
        open_browser=browser,
        http=FakeHttp(),
    )

    assert result == AuthorizationResult("strava", ("activity:read_all", "read"))
    assert opened
    assert TokenStore(tmp_path / "providers.json").get("strava")["refresh_token"] == "refresh"


def test_strava_authorization_rejects_invalid_token_response(tmp_path):
    callback = FakeCallback()

    def factory():
        return callback

    def browser(url):
        state = parse_qs(urlparse(url).query)["state"][0]
        callback.callback_url = f"http://127.0.0.1:45678/callback?code=safe-code&state={state}&scope=read,activity:read_all"
        return True

    class InvalidResponseHttp:
        def post(self, url, data):
            return httpx.Response(200, content=b"not-json")

    with pytest.raises(AuthorizationError, match="invalid response"):
        authorize_strava(
            client_id="client",
            client_secret="secret",
            tokens=TokenStore(tmp_path / "providers.json"),
            callback_factory=factory,
            open_browser=browser,
            http=InvalidResponseHttp(),
        )
