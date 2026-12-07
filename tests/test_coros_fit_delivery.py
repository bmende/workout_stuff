import base64
import hashlib
import json

import pytest
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommandError
from coaching.coros_fit import _delivery, fetch_selected_fit
from coaching.storage import Store


def test_sdk_embedded_resource_envelope_is_json_serializable():
    from mcp.types import BlobResourceContents, CallToolResult, EmbeddedResource
    from pydantic import AnyUrl

    result = CallToolResult(
        content=[
            EmbeddedResource(
                type="resource",
                resource=BlobResourceContents(
                    uri=AnyUrl("https://mcp.coros.com/synthetic.fit"),
                    mimeType="application/octet-stream",
                    blob="AA==",
                ),
            )
        ]
    )
    encoded = json.dumps(result.model_dump(by_alias=True, mode="json"))
    assert _delivery(json.loads(encoded)) == ("blob", "AA==")


def test_unknown_or_ambiguous_delivery_rejected():
    with pytest.raises(CorosCommandError):
        _delivery({"content": [{"type": "text", "text": "https://unverified.example/file"}]})


def test_embedded_fit_exact_bytes_provenance_and_idempotence(tmp_path):
    from contextlib import nullcontext

    data = minimal_fit()
    envelope = {
        "content": [
            {
                "type": "resource",
                "resource": {
                    "mimeType": "application/octet-stream",
                    "blob": base64.b64encode(data).decode(),
                },
            }
        ]
    }
    encoded = json.dumps({"response": envelope}).encode()
    root = tmp_path / "data"
    root.mkdir(mode=0o700)
    (root / "tmp").mkdir(mode=0o700)
    (root / "response.json").write_bytes(encoded)
    store = Store(root / "coaching.sqlite3")
    store.migrate()

    class Commands:
        writer_locked = False
        data_dir = root
        calls = 0

        def _writer_lock(self):
            return nullcontext()

        def fit(self, **kwargs):
            self.calls += 1
            status = store.get_state("coros:fit:synthetic:100")
            if status and status["status"] == "downloaded":
                return {"status": "already_downloaded"}
            return {
                "status": "available",
                "source": {"labelId": "synthetic", "sportType": 100},
                "provenance": {
                    "path": "response.json",
                    "sha256": hashlib.sha256(encoded).hexdigest(),
                },
            }

    commands = Commands()
    commands.store = store
    result = fetch_selected_fit(commands)
    assert result["sha256"] == hashlib.sha256(data).hexdigest()
    assert (root / "raw" / (result["sha256"] + ".fit")).read_bytes() == data
    assert fetch_selected_fit(commands)["status"] == "already_downloaded"
