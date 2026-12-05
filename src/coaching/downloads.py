"""Fail-closed HTTPS original-file retrieval with DNS/IP and redirect validation."""

from __future__ import annotations

import ipaddress
import socket
from pathlib import Path
from urllib.parse import urlparse

import httpx


class DownloadError(ValueError):
    pass


def validate_url(url: str, allowed_hosts: set[str]) -> str:
    parsed = urlparse(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.port not in (None, 443)
    ):
        raise DownloadError("FIT URL must be plain HTTPS on port 443")
    if parsed.hostname.lower() not in {h.lower() for h in allowed_hosts}:
        raise DownloadError("FIT host is not an approved provider host")
    return parsed.hostname


def assert_public_host(host: str, resolver=socket.getaddrinfo) -> None:
    try:
        addresses = resolver(host, 443, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise DownloadError("FIT host could not be resolved") from exc
    for result in addresses:
        ip = ipaddress.ip_address(result[4][0])
        if not ip.is_global:
            raise DownloadError("FIT host resolved to a non-public address")


def download_fit(
    url: str,
    destination: Path,
    allowed_hosts: set[str],
    *,
    client: httpx.Client | None = None,
    resolver=socket.getaddrinfo,
    max_bytes: int = 50_000_000,
    redirects: int = 3,
) -> Path:
    client = client or httpx.Client(timeout=httpx.Timeout(20, connect=5), follow_redirects=False)
    for _ in range(redirects + 1):
        host = validate_url(url, allowed_hosts)
        assert_public_host(host, resolver)
        with client.stream("GET", url, headers={}) as response:
            if response.is_redirect:
                target = response.headers.get("location")
                if not target:
                    raise DownloadError("redirect lacks location")
                url = str(response.url.join(target))
                continue
            if response.status_code != 200:
                raise DownloadError(f"FIT download returned {response.status_code}")
            length = response.headers.get("content-length")
            try:
                expected_length = int(length) if length is not None else None
            except ValueError as exc:
                raise DownloadError("FIT download has an invalid content length") from exc
            if expected_length is not None and (expected_length < 0 or expected_length > max_bytes):
                raise DownloadError("FIT download exceeds byte limit")
            temporary = destination.with_suffix(destination.suffix + ".part")
            total = 0
            destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            with temporary.open("wb") as file:
                for chunk in response.iter_bytes():
                    total += len(chunk)
                    if total > max_bytes:
                        temporary.unlink(missing_ok=True)
                        raise DownloadError("FIT download exceeds byte limit")
                    file.write(chunk)
            if expected_length is not None and total != expected_length:
                temporary.unlink(missing_ok=True)
                raise DownloadError("truncated FIT download")
            temporary.replace(destination)
            destination.chmod(0o600)
            return destination
    raise DownloadError("FIT redirect limit exceeded")
