"""Fail-closed retrieval of original FIT files from approved HTTPS hosts."""

from __future__ import annotations

import hashlib
import http.client
import ipaddress
import os
import socket
import ssl
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import urljoin, urlparse

import httpx

from .fit_decode import MAX_FIT_BYTES, DecodedFit, FitDecodeError, decode_fit


class DownloadError(ValueError):
    """A download was rejected before a validated FIT file could be stored."""


Resolver = Callable[..., list[tuple[Any, ...]]]


def validate_url(url: str, allowed_hosts: set[str]) -> str:
    """Return the approved hostname for a plain, exact-host HTTPS URL."""
    try:
        parsed = urlparse(url)
        port = parsed.port
    except ValueError as exc:
        raise DownloadError("FIT URL must be plain HTTPS on port 443") from exc
    allowed = {host.lower() for host in allowed_hosts}
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or port not in (None, 443)
        or parsed.hostname.lower() not in allowed
    ):
        raise DownloadError("FIT URL must be plain HTTPS on an approved host and port 443")
    return parsed.hostname


def _public_addresses(host: str, resolver: Resolver) -> list[tuple[int, str]]:
    """Resolve a host once and reject it unless every answer is globally routable."""
    try:
        results = resolver(host, 443, type=socket.SOCK_STREAM)
    except (OSError, ValueError) as exc:
        raise DownloadError("FIT host could not be resolved") from exc
    addresses: list[tuple[int, str]] = []
    for family, _socktype, _protocol, _canonname, sockaddr in results:
        try:
            address = str(sockaddr[0])
            public = ipaddress.ip_address(address).is_global
        except ValueError as exc:
            raise DownloadError("FIT host resolved to an invalid address") from exc
        if not public:
            raise DownloadError("FIT host resolved to a non-public address")
        if family in (socket.AF_INET, socket.AF_INET6):
            addresses.append((family, address))
    if not addresses:
        raise DownloadError("FIT host could not be resolved")
    return addresses


def assert_public_host(host: str, resolver: Resolver = socket.getaddrinfo) -> None:
    """Check that a hostname resolves only to public IP addresses."""
    _public_addresses(host, resolver)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """TLS connection to one resolved IP while verifying the requested hostname."""

    def __init__(self, host: str, address: str, timeout: float) -> None:
        super().__init__(host, port=443, timeout=timeout, context=ssl.create_default_context())
        self._address = address

    def connect(self) -> None:
        # Do not call the parent implementation: it would resolve ``self.host`` again.
        raw_socket = socket.create_connection((self._address, 443), self.timeout)
        self.sock = self._context.wrap_socket(raw_socket, server_hostname=self.host)


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise DownloadError("FIT download exceeded total deadline")
    return remaining


def _pinned_response(
    url: str,
    resolver: Resolver,
    deadline: float,
    connect_timeout: float,
    *,
    budget=None,
) -> tuple[http.client.HTTPResponse, _PinnedHTTPSConnection]:
    """Open one request using an IP resolved immediately before its TCP connection."""
    parsed = urlparse(url)
    host = parsed.hostname
    assert host is not None  # ``validate_url`` has already checked this.
    # Resolution and address validation occur at connection time, and the selected
    # address is passed directly to create_connection so it cannot be re-resolved.
    _family, address = _public_addresses(host, resolver)[0]
    timeout = min(connect_timeout, _remaining(deadline))
    if budget is not None:
        budget.admit()
    connection = _PinnedHTTPSConnection(host, address, timeout)
    target = parsed.path or "/"
    if parsed.query:
        target = f"{target}?{parsed.query}"
    try:
        connection.request(
            "GET",
            target,
            headers={"Host": host, "Accept": "application/octet-stream", "Connection": "close"},
        )
        response = connection.getresponse()
    except (OSError, ssl.SSLError, http.client.HTTPException) as exc:
        connection.close()
        raise DownloadError("FIT download connection failed") from exc

    class ResponseAdapter:
        status_code = response.status
        headers = response.headers

        def iter_bytes(self):
            while True:
                if connection.sock is not None:
                    connection.sock.settimeout(min(connect_timeout, _remaining(deadline)))
                chunk = response.read(64 * 1024)
                if not chunk:
                    break
                yield chunk

        def close(self):
            response.close()

    return ResponseAdapter(), connection


def _mock_response(
    url: str,
    transport: httpx.MockTransport,
    deadline: float,
    connect_timeout: float,
    read_timeout: float,
) -> tuple[httpx.Response, httpx.Client]:
    """Issue an isolated test request; production downloads never use httpx transports."""
    timeout = min(_remaining(deadline), max(connect_timeout, read_timeout))
    client = httpx.Client(
        transport=transport,
        follow_redirects=False,
        trust_env=False,
        timeout=httpx.Timeout(
            timeout, connect=min(connect_timeout, timeout), read=min(read_timeout, timeout)
        ),
        headers={"Accept": "application/octet-stream", "Connection": "close"},
    )
    try:
        response = client.send(client.build_request("GET", url), stream=True)
    except httpx.HTTPError as exc:
        client.close()
        raise DownloadError("FIT download connection failed") from exc
    return response, client


def _iter_response_bytes(response: Any, deadline: float) -> Iterator[bytes]:
    try:
        for chunk in response.iter_bytes():
            _remaining(deadline)
            yield chunk
    except (httpx.HTTPError, OSError, http.client.HTTPException) as exc:
        raise DownloadError("FIT download read failed") from exc


def _validate_fit(path: Path | BinaryIO) -> DecodedFit:
    """Verify a complete FIT and return the parser identity, without retaining samples."""
    try:
        if isinstance(path, Path):
            with path.open('rb') as handle:
                data = handle.read(MAX_FIT_BYTES + 1)
        else:
            data = path.read(MAX_FIT_BYTES + 1)
        return _validate_fit_bytes(data)
    except OSError:
        raise DownloadError('download is not a readable FIT file') from None


def _validate_fit_bytes(data: bytes) -> DecodedFit:
    try:
        return decode_fit(data, collect=False, allow_strict_chains=True)
    except FitDecodeError as exc:
        raise DownloadError(f'download is not a readable FIT file ({exc})') from None


@dataclass(frozen=True, repr=False)
class _DownloadReceipt:
    request_url_sha256: str
    final_url_sha256: str
    sha256: str
    size: int


def download_fit(
    url: str,
    destination: Path,
    allowed_hosts: set[str],
    *,
    resolver: Resolver = socket.getaddrinfo,
    max_bytes: int = 50_000_000,
    redirects: int = 3,
    connect_timeout: float = 5.0,
    read_timeout: float = 15.0,
    total_timeout: float = 20.0,
    test_transport: httpx.MockTransport | None = None,
    client: object | None = None,
    with_receipt: bool = False,
    budget=None,
) -> Path | _DownloadReceipt:
    """Download, fully validate, and atomically promote an approved FIT file.

    Production requests use no proxy, cookie jar, ambient environment settings, or
    caller-provided HTTP client. ``test_transport`` is deliberately limited to
    ``httpx.MockTransport`` so tests can model responses without a network.
    """
    if client is not None:
        raise DownloadError("caller-provided HTTP clients are not supported for FIT downloads")
    if test_transport is not None and not isinstance(test_transport, httpx.MockTransport):
        raise DownloadError("only httpx.MockTransport may be injected for FIT download tests")
    if max_bytes < 1 or redirects < 0 or min(connect_timeout, read_timeout, total_timeout) <= 0:
        raise ValueError("download limits and timeouts must be positive")

    deadline = time.monotonic() + total_timeout
    current_url = url
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary_name: str | None = None
    try:
        for _ in range(redirects + 1):
            host = validate_url(current_url, allowed_hosts)
            # The mock path still validates DNS/redirect policy. The production path
            # pins the immediately resolved address in _PinnedHTTPSConnection.
            if test_transport is not None:
                assert_public_host(host, resolver)
                if budget is not None:
                    budget.admit()
                response, closer = _mock_response(
                    current_url, test_transport, deadline, connect_timeout, read_timeout
                )
            else:
                response, closer = _pinned_response(
                    current_url, resolver, deadline, connect_timeout, budget=budget
                )
            try:
                body = budget.body() if budget is not None else None
                if budget is not None:
                    budget.check_status(response.status_code, response.headers)
                if 300 <= response.status_code < 400:
                    location = response.headers.get("location")
                    if not location:
                        raise DownloadError("FIT redirect lacks location")
                    current_url = urljoin(current_url, location)
                    continue
                if response.status_code != 200:
                    raise DownloadError(f"FIT download returned {response.status_code}")
                if response.headers.get("content-encoding", "identity").lower() != "identity":
                    raise DownloadError("encoded FIT transfer is not supported")
                try:
                    length_value = response.headers.get("content-length")
                    expected_length = int(length_value) if length_value is not None else None
                except ValueError as exc:
                    raise DownloadError("FIT download has an invalid content length") from exc
                if expected_length is not None and (
                    expected_length < 0 or expected_length > max_bytes
                ):
                    raise DownloadError("FIT download exceeds byte limit")

                if body is not None:
                    body.check_length(expected_length)

                fd, temporary_name = tempfile.mkstemp(
                    dir=destination.parent, prefix=f".{destination.name}.", suffix=".download.tmp"
                )
                os.fchmod(fd, 0o600)
                total = 0
                digest = hashlib.sha256() if with_receipt else None
                with os.fdopen(fd, "wb") as file:
                    for chunk in _iter_response_bytes(response, deadline):
                        total += len(chunk)
                        if body is not None:
                            body.charge('raw_bytes', len(chunk))
                            body.charge('decoded_bytes', len(chunk))
                        if total > max_bytes:
                            raise DownloadError("FIT download exceeds byte limit")
                        file.write(chunk)
                        if digest is not None:
                            digest.update(chunk)
                    file.flush()
                    os.fsync(file.fileno())
                if expected_length is not None and total != expected_length:
                    raise DownloadError("truncated FIT download")
                _validate_fit(Path(temporary_name))
                os.replace(temporary_name, destination)
                temporary_name = None
                destination.chmod(0o600)
                if digest is not None:
                    return _DownloadReceipt(
                        hashlib.sha256(url.encode()).hexdigest(),
                        hashlib.sha256(current_url.encode()).hexdigest(), digest.hexdigest(), total,
                    )
                return destination
            finally:
                response.close()
                closer.close()
        raise DownloadError("FIT redirect limit exceeded")
    finally:
        if temporary_name is not None:
            Path(temporary_name).unlink(missing_ok=True)
