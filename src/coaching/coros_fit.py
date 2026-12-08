"""Explicit single-activity FIT acquisition; unknown delivery formats fail closed."""

import base64
import hashlib
import json
import os
import re
import stat
import tempfile
from contextlib import ExitStack
from pathlib import Path

from .coros_commands import _LOCK, CorosCommandError
from .downloads import download_fit
from .fit import MAX_FIT_BYTES
from .legacy_fit import _DIR_FLAGS, _private_directory
from .live_fit import LiveFitError, checked_source, commit_live_fit, fit_namespace

_DELIVERY_ERROR = "FIT delivery format unavailable or ambiguous; private response review required"
_FIT_MIME_TYPES = {"application/octet-stream", "application/vnd.ant.fit", "application/fit"}


def _check_response_identity(claims, pair):
    for field, expected_type in (("labelId", str), ("sportType", int)):
        if field in claims:
            value = claims[field]
            if type(value) is not expected_type or value != pair[field]:
                raise CorosCommandError(
                    "FIT response identity does not match the selected activity"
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
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or not 0 < info.st_size <= limit):
            raise LiveFitError("COROS FIT input is unsafe or exceeds byte limit")
        data = handle.read(info.st_size + 1)
        if len(data) != info.st_size:
            raise LiveFitError("COROS FIT input changed during read")
        return data


def _response(namespace, provenance, tool, pair):
    path, digest = provenance["path"], provenance["sha256"]
    match = re.fullmatch(r"raw/coros-mcp/(-?\d+-" + tool + r"-([a-f0-9]{16})\.json)", path)
    if not match or not re.fullmatch(r"[a-f0-9]{64}", digest) or match[2] != digest[:16]:
        raise LiveFitError("invalid private FIT response reference")
    with ExitStack() as dirs:
        fd = namespace.data_fd
        for component in ("raw", "coros-mcp"):
            fd = os.open(component, _DIR_FLAGS, dir_fd=fd)
            dirs.callback(os.close, fd)
            _private_directory(fd)
        encoded = _private_bytes(fd, match[1], 68_000_000)
    if hashlib.sha256(encoded).hexdigest() != digest:
        raise LiveFitError("private FIT response integrity check failed")
    try:
        saved = json.loads(encoded)
        arguments = saved["arguments"]
        if (saved["tool"] != tool or not isinstance(arguments, dict)
                or arguments.get("labelId") != pair["labelId"]
                or type(arguments.get("sportType")) is not int
                or arguments["sportType"] != pair["sportType"]):
            raise ValueError
        return saved["response"]
    except (KeyError, TypeError, ValueError, RecursionError):
        raise LiveFitError("private FIT response request identity could not be verified") from None


def _fit_bytes(commands, kind, value, allowed_hosts):
    if kind == "blob":
        if len(value) > 67_000_000:
            raise CorosCommandError("embedded FIT exceeds byte limit")
        try:
            return base64.b64decode(value, validate=True)
        except ValueError:
            raise CorosCommandError("invalid embedded FIT encoding") from None
    if not allowed_hosts:
        raise CorosCommandError("FIT download host not verified; explicit approved hosts required")
    with ExitStack() as dirs:
        from .legacy_fit import _open_data_directory

        _open_data_directory(commands.data_dir / "tmp", dirs)
        with tempfile.TemporaryDirectory(dir=commands.data_dir / "tmp") as directory:
            candidate = Path(directory) / "provider.fit"
            download_fit(value, candidate, set(allowed_hosts))
            fd = _open_data_directory(candidate.parent, dirs)
            return _private_bytes(fd, candidate.name, MAX_FIT_BYTES)


def fetch_selected_fit(commands, *, allowed_hosts=frozenset(), direct=True):
    """Hold the writer lock across request, validation, and verified completion."""
    with _LOCK, commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            tool = "downloadActivityFitFiles" if direct else "queryActivityFitFileDownloadUrls"
            pair = commands._selected()
            with fit_namespace(commands) as namespace:
                with namespace.connection() as db:
                    source_id = checked_source(db, pair)
                result = commands.fit(tool=tool)
                if result["status"] == "already_downloaded":
                    return result
                provenance = result["provenance"]
                kind, value = _delivery(_response(namespace, provenance, tool, pair), pair)
                data = _fit_bytes(commands, kind, value, allowed_hosts)
                digest, size = commit_live_fit(
                    namespace, pair, source_id, data, tool=tool, delivery=kind,
                    provenance=provenance,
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
