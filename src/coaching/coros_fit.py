"""Explicit single-activity FIT acquisition; unknown delivery formats fail closed."""

import base64
import hashlib
import json
import tempfile
from importlib.metadata import version
from pathlib import Path

from .coros_commands import CorosCommandError
from .downloads import download_fit
from .fit import import_fit


def _delivery(envelope):
    """Accept standard embedded binary resources or explicit structured URL fields."""
    embedded = []
    urls = []
    for block in envelope.get("content", []):
        if block.get("type") == "resource":
            resource = block.get("resource", {})
            if resource.get("blob") and resource.get("mimeType") in {
                "application/octet-stream",
                "application/vnd.ant.fit",
                "application/fit",
            }:
                embedded.append(resource["blob"])
    structured = envelope.get("structuredContent")
    if isinstance(structured, dict):
        files = structured.get("files", [])
        if isinstance(files, list):
            for item in files:
                if isinstance(item, dict) and isinstance(item.get("downloadUrl"), str):
                    urls.append(item["downloadUrl"])
    if len(embedded) + len(urls) != 1:
        raise CorosCommandError(
            "FIT delivery format unavailable or ambiguous; private response review required"
        )
    return ("blob", embedded[0]) if embedded else ("url", urls[0])


def fetch_selected_fit(commands, *, allowed_hosts=frozenset(), direct=True):
    """Caller need not lock: one writer lock spans request, validation and storage."""
    with commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            result = commands.fit(
                tool="downloadActivityFitFiles" if direct else "queryActivityFitFileDownloadUrls"
            )
            if result["status"] == "already_downloaded":
                return result
            provenance = result["provenance"]
            path = commands.data_dir / provenance["path"]
            encoded = path.read_bytes()
            if hashlib.sha256(encoded).hexdigest() != provenance["sha256"]:
                raise CorosCommandError("private FIT response integrity check failed")
            envelope = json.loads(encoded)["response"]
            kind, value = _delivery(envelope)
            with tempfile.TemporaryDirectory(dir=commands.data_dir / "tmp") as directory:
                candidate = Path(directory) / "provider.fit"
                if kind == "blob":
                    if len(value) > 67_000_000:
                        raise CorosCommandError("embedded FIT exceeds byte limit")
                    try:
                        data = base64.b64decode(value, validate=True)
                    except ValueError:
                        raise CorosCommandError("invalid embedded FIT encoding") from None
                    if len(data) > 50_000_000:
                        raise CorosCommandError("embedded FIT exceeds byte limit")
                    candidate.touch(mode=0o600)
                    candidate.write_bytes(data)
                    from .downloads import _validate_fit

                    _validate_fit(candidate)
                else:
                    if not allowed_hosts:
                        raise CorosCommandError(
                            "FIT download host not verified; explicit approved hosts required"
                        )
                    download_fit(value, candidate, set(allowed_hosts))
                digest, stored = import_fit(candidate, commands.data_dir / "raw")
                commands.store.store_original_file(
                    digest,
                    str(stored.relative_to(commands.data_dir)),
                    "coros_provided_fit",
                    stored.stat().st_size,
                    "fitdecode==" + version("fitdecode"),
                )
            pair = result["source"]
            commands.store.set_state(
                f"coros:fit:{pair['labelId']}:{pair['sportType']}",
                {"status": "downloaded", "sha256": digest, "response_provenance": provenance},
            )
            return {
                "source": pair,
                "status": "downloaded",
                "sha256": digest,
                "bytes": stored.stat().st_size,
                "source_description": "COROS-provided FIT",
            }
        finally:
            commands.writer_locked = prior
