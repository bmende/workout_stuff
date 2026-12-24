"""Explicit single-activity FIT acquisition; unknown delivery formats fail closed."""

import base64
import hashlib
import os
import re
import stat
import tempfile
from contextlib import ExitStack
from pathlib import Path

from .coros_commands import _LOCK, CorosCommandError
from .downloads import download_fit
from .fit import MAX_FIT_BYTES
from .legacy_fit import _DIGEST, _Unresolved
from .live_fit import (
    LiveFitError,
    _directory,
    _json_hash,
    _snapshot,
    checked_source,
    commit_live_fit,
    fit_namespace,
    verified_completion,
)
from .strict_json import strict_json_loads

_RESPONSE_PATH = re.compile(
    r'raw/coros-mcp/(-?[0-9]{1,20}-(downloadActivityFitFiles|queryActivityFitFileDownloadUrls)'
    r'-([a-f0-9]{16})(?:-([a-f0-9]{32}))?\.json)',
)

_DELIVERY_ERROR = "FIT delivery format unavailable or ambiguous; private response review required"
_FIT_MIME_TYPES = {"application/octet-stream", "application/vnd.ant.fit", "application/fit"}


def _check_response_identity(claims, pair):
    for field, expected_type in (("labelId", str), ("sportType", int)):
        if field in claims:
            value = claims[field]
            if type(value) is not expected_type or value != pair[field]:
                raise CorosFitBlocked(
                    'identity', 'FIT response identity does not match the selected activity',
                )


def _delivery(envelope, pair):
    """Select one supported delivery; check explicit claims without interpreting opaque data."""
    candidates = []
    if not isinstance(envelope, dict) or envelope.get("isError"):
        raise CorosCommandError("invalid FIT response envelope")
    _check_response_identity(envelope, pair)
    content = envelope.get("content", [])
    if not isinstance(content, list):
        raise CorosCommandError(_DELIVERY_ERROR)
    for block in content:
        if not isinstance(block, dict) or not isinstance(block.get("type"), str):
            raise CorosCommandError(_DELIVERY_ERROR)
        if block["type"] != "resource":
            continue
        resource = block.get("resource")
        if not isinstance(resource, dict):
            raise CorosCommandError(_DELIVERY_ERROR)
        mime = resource.get("mimeType")
        if "mimeType" in resource and not isinstance(mime, str):
            raise CorosCommandError(_DELIVERY_ERROR)
        if "blob" in resource:
            blob = resource["blob"]
            if not isinstance(blob, str) or not blob:
                raise CorosCommandError(_DELIVERY_ERROR)
            if mime in _FIT_MIME_TYPES:
                candidates.append(("blob", blob, (block, resource)))
    structured = envelope.get("structuredContent")
    if structured is not None:
        if not isinstance(structured, dict):
            raise CorosCommandError(_DELIVERY_ERROR)
        _check_response_identity(structured, pair)
        files = structured.get("files", [])
        if not isinstance(files, list):
            raise CorosCommandError(_DELIVERY_ERROR)
        for item in files:
            if not isinstance(item, dict):
                raise CorosCommandError(_DELIVERY_ERROR)
            if "downloadUrl" in item:
                url = item["downloadUrl"]
                if not isinstance(url, str) or not url:
                    raise CorosCommandError(_DELIVERY_ERROR)
                candidates.append(("url", url, (item,)))
    if len(candidates) != 1:
        raise CorosCommandError(_DELIVERY_ERROR)
    kind, value, claim_objects = candidates[0]
    for claims in claim_objects:
        _check_response_identity(claims, pair)
    return kind, value


def _private_bytes(dir_fd, name, limit):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or not 0 < info.st_size <= limit
        ):
            raise LiveFitError("COROS FIT input is unsafe or exceeds byte limit")
        data = handle.read(info.st_size + 1)
        if len(data) != info.st_size:
            raise LiveFitError("COROS FIT input changed during read")
        return data


def _response_reference(path, digest):
    match = _RESPONSE_PATH.fullmatch(path) if isinstance(path, str) else None
    if not match or not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise _Unresolved('invalid_response_reference')
    name, tool, prefix, observation_id = match.groups()
    if prefix != digest[:16]:
        raise _Unresolved('invalid_response_reference')
    return name, tool, observation_id


def _response(raw, provenance, tool, pair, files):
    path, digest = provenance.get('path'), provenance.get('sha256')
    name, observed_tool, observation_id = _response_reference(path, digest)
    if tool != observed_tool or provenance.get('observation_id') != observation_id:
        raise _Unresolved('invalid_response_reference')
    directory = _directory(raw, 'coros-mcp', files, missing='missing_response')
    try:
        encoded, pin = _snapshot(directory, name, 68_000_000, files)
    except _Unresolved as exc:
        raise _Unresolved("response_" + str(exc)) from None
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise _Unresolved("response_digest_mismatch")
    try:
        saved = strict_json_loads(encoded.decode('utf-8'))
        arguments = saved["arguments"]
        if (
            ('observation_id' in saved) != (observation_id is not None)
            or saved.get('observation_id') != observation_id
            or saved["tool"] != tool
            or not isinstance(arguments, dict)
            or arguments.get("labelId") != pair["labelId"]
            or type(arguments.get("sportType")) is not int
            or arguments["sportType"] != pair["sportType"]
            or set(arguments) - {"labelId", "sportType", "limit"}
            or (
                "limit" in arguments
                and (type(arguments["limit"]) is not int or arguments["limit"] != 1)
            )
        ):
            raise ValueError
        envelope = saved["response"]
    except (KeyError, TypeError, ValueError, RecursionError):
        raise _Unresolved("invalid_response_request") from None
    kind, value = _delivery(envelope, pair)
    return kind, value, _json_hash(arguments), pin, saved.get('acquired_at')


def _embedded(value):
    if len(value) > ((MAX_FIT_BYTES + 2) // 3) * 4:
        raise _Unresolved("invalid_embedded_size")
    try:
        return base64.b64decode(value, validate=True)
    except ValueError:
        raise _Unresolved("invalid_embedded_encoding") from None


def _retrieve(commands, value, allowed_hosts):
    if not allowed_hosts:
        raise CorosCommandError("FIT download host not verified; explicit approved hosts required")
    with ExitStack() as dirs:
        from .legacy_fit import _open_data_directory

        _open_data_directory(commands.data_dir / "tmp", dirs)
        with tempfile.TemporaryDirectory(dir=commands.data_dir / "tmp") as directory:
            candidate = Path(directory) / "provider.fit"
            receipt = commands._with_cooldown(lambda: download_fit(
                value, candidate, set(allowed_hosts), with_receipt=True, budget=commands.budget,
            ))
            fd = _open_data_directory(candidate.parent, dirs)
            return _private_bytes(fd, candidate.name, MAX_FIT_BYTES), receipt


class CorosFitBlocked(CorosCommandError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def fetch_selected_fit(commands, *, allowed_hosts=frozenset(), direct=True):
    return fetch_fit(commands, allowed_hosts=allowed_hosts, direct=direct)


def fetch_fit(commands, *, pair=None, source_id=None, on_admit=None,
              allowed_hosts=frozenset(), direct=True, allow_request=True, refresh_id=None):
    """Hold the writer lock across request, validation, and verified completion."""
    with _LOCK, commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            tool = "downloadActivityFitFiles" if direct else "queryActivityFitFileDownloadUrls"
            if pair is None:
                pair = commands._selected()
            with fit_namespace(commands) as namespace:
                try:
                    with namespace.connection() as db:
                        source = checked_source(db, pair, snapshot=True)
                        if source_id is not None and source[0] != source_id:
                            raise _Unresolved('source_identity_mismatch')
                        if refresh_id is not None and not db.execute(
                            """SELECT 1 FROM coros_fit_refreshes r JOIN coros_fit_jobs j
                               ON r.source_id=j.source_id WHERE r.id=? AND r.source_id=?
                               AND r.state='pending' AND j.state='completed'""",
                            (refresh_id, source[0]),
                        ).fetchone():
                            raise CorosCommandError('explicit COROS FIT refresh is not pending')
                except _Unresolved:
                    raise CorosFitBlocked(
                        'identity', 'COROS FIT source identity could not be verified',
                    ) from None
                if refresh_id is None and verified_completion(commands, pair):
                    return {'source': pair, 'status': 'already_downloaded'}
                if not allow_request:
                    return {'source': pair, 'status': 'attempt_limit'}
                result = commands._request_fit(tool, pair, on_admit=on_admit)
                digest, size = commit_live_fit(
                    namespace,
                    pair,
                    source,
                    tool=tool,
                    provenance=result["provenance"],
                    retrieve=lambda value: _retrieve(
                        commands, value, allowed_hosts if not direct else frozenset(),
                    ),
                    job_clock=commands.clock,
                    refresh_id=refresh_id,
                )
            return {
                "source": pair,
                "status": "downloaded",
                "sha256": digest,
                "bytes": size,
                "source_description": "COROS-provided FIT",
            }
        except LiveFitError as exc:
            raise CorosCommandError(str(exc)) from None
        finally:
            commands.writer_locked = prior
