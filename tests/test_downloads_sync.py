import socket
from datetime import UTC, datetime

import httpx
import pytest

from coaching.downloads import DownloadError, assert_public_host, download_fit, validate_url
from coaching.storage import Store
from coaching.sync import Scheduler


def test_coros_fit_download_url_validation():
    assert validate_url("https://mcp.coros.com/file.fit", {"mcp.coros.com"}) == "mcp.coros.com"
    with pytest.raises(DownloadError):
        validate_url("http://mcp.coros.com/x", {"mcp.coros.com"})
    with pytest.raises(DownloadError):
        validate_url("https://evil.example/x", {"mcp.coros.com"})

    def private(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))]

    with pytest.raises(DownloadError):
        assert_public_host("mcp.coros.com", private)


class ResponseContext:
    def __init__(self, response):
        self.response = response

    def __enter__(self):
        return self.response

    def __exit__(self, exc_type, exc, traceback):
        return False


class FakeStreamClient:
    def __init__(self, responses):
        self.responses = iter(responses)

    def stream(self, method, url, headers):
        return ResponseContext(next(self.responses))


def public_resolver(host, port, type):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]


def test_coros_fit_download_rejects_redirect_downgrade_and_oversize(tmp_path):
    downgrade = httpx.Response(
        302,
        headers={"location": "http://mcp.coros.com/file.fit"},
        request=httpx.Request("GET", "https://mcp.coros.com/file.fit"),
    )
    with pytest.raises(DownloadError, match="HTTPS"):
        download_fit(
            "https://mcp.coros.com/file.fit",
            tmp_path / "x.fit",
            {"mcp.coros.com"},
            client=FakeStreamClient([downgrade]),
            resolver=public_resolver,
        )

    oversized = httpx.Response(200, headers={"content-length": "99"}, content=b"x" * 99)
    with pytest.raises(DownloadError, match="byte limit"):
        download_fit(
            "https://mcp.coros.com/file.fit",
            tmp_path / "x.fit",
            {"mcp.coros.com"},
            client=FakeStreamClient([oversized]),
            resolver=public_resolver,
            max_bytes=10,
        )

    malformed = httpx.Response(200, headers={"content-length": "unknown"})
    with pytest.raises(DownloadError, match="invalid content length"):
        download_fit(
            "https://mcp.coros.com/file.fit",
            tmp_path / "x.fit",
            {"mcp.coros.com"},
            client=FakeStreamClient([malformed]),
            resolver=public_resolver,
        )


def test_scheduled_sync_controlled_clock(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    store.migrate()

    def controlled_clock():
        return datetime(2025, 1, 1, tzinfo=UTC)

    scheduler = Scheduler(store, tmp_path / "lock", controlled_clock)
    calls = []
    scheduler.set_enabled("strava", True)
    assert scheduler.run_due({"strava": lambda: calls.append(1)}) == {"strava": "ok"}
    assert scheduler.run_due({"strava": lambda: calls.append(1)}) == {"strava": "not_due"}
    assert calls == [1]
    scheduler.set_enabled("coros", True)
    assert scheduler.run_due({"strava": lambda: calls.append(1)}) == {
        "coros": "not_configured",
        "strava": "not_due",
    }


def test_scheduled_sync_honors_retry_backoff(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    store.migrate()

    def controlled_clock():
        return datetime(2025, 1, 1, tzinfo=UTC)

    def failing_job():
        raise RuntimeError("offline")

    scheduler = Scheduler(store, tmp_path / "lock", controlled_clock)
    scheduler.set_enabled("strava", True)

    assert scheduler.run_due({"strava": failing_job}) == {"strava": "failed"}
    assert scheduler.run_due({"strava": lambda: None}) == {"strava": "not_due"}
