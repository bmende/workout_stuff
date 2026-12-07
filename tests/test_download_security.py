import os
import socket
import stat

import httpx
import pytest

from coaching.downloads import DownloadError, download_fit, validate_url

ALLOWED = {"files.example.test"}


def public_resolver(host, port, type):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port))]


def private_resolver(host, port, type):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]


def transport_for(*responses):
    responses = iter(responses)
    return httpx.MockTransport(lambda request: next(responses))


@pytest.mark.parametrize(
    "url",
    [
        "http://files.example.test/file.fit",
        "https://other.example.test/file.fit",
        "https://user@files.example.test/file.fit",
        "https://files.example.test:444/file.fit",
    ],
)
def test_only_plain_default_port_https_exact_host_is_allowed(url):
    with pytest.raises(DownloadError):
        validate_url(url, ALLOWED)


def test_every_redirect_is_revalidated_before_request(tmp_path):
    redirect = httpx.Response(302, headers={"location": "https://other.example.test/file.fit"})
    with pytest.raises(DownloadError, match="approved host"):
        download_fit(
            "https://files.example.test/first.fit",
            tmp_path / "download.fit",
            ALLOWED,
            resolver=public_resolver,
            test_transport=transport_for(redirect),
        )


def test_private_dns_is_rejected_before_mock_transport_receives_request(tmp_path):
    called = False

    def handler(request):
        nonlocal called
        called = True
        return httpx.Response(200, content=b"anything")

    with pytest.raises(DownloadError, match="non-public"):
        download_fit(
            "https://files.example.test/file.fit",
            tmp_path / "download.fit",
            ALLOWED,
            resolver=private_resolver,
            test_transport=httpx.MockTransport(handler),
        )
    assert not called


def test_injected_client_or_non_mock_transport_is_refused(tmp_path):
    with pytest.raises(DownloadError, match="caller-provided"):
        download_fit(
            "https://files.example.test/file.fit",
            tmp_path / "download.fit",
            ALLOWED,
            client=httpx.Client(headers={"Authorization": "Bearer secret"}),
        )
    with pytest.raises(DownloadError, match="MockTransport"):
        download_fit(
            "https://files.example.test/file.fit",
            tmp_path / "download.fit",
            ALLOWED,
            test_transport=object(),  # type: ignore[arg-type]
        )


def test_bad_or_oversize_content_is_removed_not_promoted(tmp_path):
    destination = tmp_path / "download.fit"
    with pytest.raises(DownloadError, match="byte limit"):
        download_fit(
            "https://files.example.test/file.fit",
            destination,
            ALLOWED,
            resolver=public_resolver,
            max_bytes=3,
            test_transport=transport_for(httpx.Response(200, content=b"1234")),
        )
    assert not destination.exists()
    assert not list(tmp_path.glob(".download.fit.*.download.tmp"))

    with pytest.raises(DownloadError, match="readable FIT"):
        download_fit(
            "https://files.example.test/file.fit",
            destination,
            ALLOWED,
            resolver=public_resolver,
            test_transport=transport_for(httpx.Response(200, content=b"not a FIT")),
        )
    assert not destination.exists()
    assert not list(tmp_path.glob(".download.fit.*.download.tmp"))


def test_destination_is_only_promoted_after_full_fit_validation(tmp_path, monkeypatch):
    # A valid-looking header followed by truncated data must be rejected by consuming
    # fitdecode's complete frame stream rather than accepting the first frame.
    destination = tmp_path / "download.fit"
    partial_fit = b".FIT\x10\x00\x00\x00\x00\x00\x00\x00\x0e\x00\x00\x00"
    with pytest.raises(DownloadError, match="readable FIT"):
        download_fit(
            "https://files.example.test/file.fit",
            destination,
            ALLOWED,
            resolver=public_resolver,
            test_transport=transport_for(httpx.Response(200, content=partial_fit)),
        )
    assert not destination.exists()


def test_promoted_file_is_owner_only_when_validation_succeeds(tmp_path, monkeypatch):
    destination = tmp_path / "download.fit"

    # Isolate file-promotion behavior from fitdecode fixture construction: the production
    # function still calls its full-frame validator before promotion.
    monkeypatch.setattr("coaching.downloads._validate_fit", lambda path: None)
    result = download_fit(
        "https://files.example.test/file.fit",
        destination,
        ALLOWED,
        resolver=public_resolver,
        test_transport=transport_for(httpx.Response(200, content=b"validated elsewhere")),
    )
    assert result == destination
    assert stat.S_IMODE(os.stat(destination).st_mode) == 0o600
