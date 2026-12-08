import base64
import hashlib
import json
import sqlite3

import pytest
from test_coros_commands import TOOLS
from test_storage_safety import minimal_fit

from coaching.coros_commands import CorosCommandError, CorosCommands
from coaching.coros_fit import _delivery, fetch_selected_fit
from coaching.downloads import DownloadError
from coaching.storage import Store

PAIR = {"labelId": "synthetic", "sportType": 100}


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
    assert _delivery(json.loads(encoded), PAIR) == ("blob", "AA==")


def test_unknown_or_ambiguous_delivery_rejected():
    with pytest.raises(CorosCommandError):
        _delivery({"content": [{"type": "text", "text": "https://unverified.example/file"}]}, PAIR)


def embedded_fit(data):
    return {"content": [{"type": "resource", "resource": {
        "mimeType": "application/octet-stream", "blob": base64.b64encode(data).decode(),
    }}]}


@pytest.fixture
def live(tmp_path):
    (tmp_path / "raw").mkdir(mode=0o700)
    (tmp_path / "raw/coros-mcp-tools.json").write_text(json.dumps({"tools": TOOLS}))
    store = Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    (tmp_path / "tmp").mkdir(mode=0o700)
    store.upsert_source("coros", PAIR["labelId"], PAIR, sport="100")
    calls = []
    data = minimal_fit()

    def invoke(operation):
        calls.append(operation)
        return embedded_fit(data)

    commands = CorosCommands(tmp_path, store, invoke)
    commands.select("synthetic", 100)
    return commands, calls, data


@pytest.mark.parametrize("location", ["envelope", "structured", "resource", "url"])
@pytest.mark.parametrize("claim", [
    {"labelId": "other"}, {"sportType": 200}, {"labelId": []}, {"sportType": True},
])
def test_response_identity_claims_fail_before_completion(live, monkeypatch, location, claim):
    commands, calls, data = live
    response = embedded_fit(data)
    if location == "url":
        response = {"structuredContent": {"files": [
            {"downloadUrl": "https://example.test/synthetic.fit", **claim},
        ]}}
    elif location == "structured":
        response["structuredContent"] = claim
    elif location == "resource":
        response["content"][0]["resource"].update(claim)
    else:
        response.update(claim)

    def invoke(operation):
        calls.append(operation)
        return response

    commands.invoke = invoke
    monkeypatch.setattr("coaching.coros_fit.download_fit", lambda *a: pytest.fail("URL followed"))
    for _ in range(2):
        with pytest.raises(CorosCommandError, match="FIT response identity does not match"):
            fetch_selected_fit(commands, direct=location != "url", allowed_hosts={"example.test"})
    assert len(calls) == 2
    assert all(call.arguments == {**PAIR, "limit": 1} for call in calls)
    with commands.store.connection() as db:
        for table in ("original_files", "live_fit_acquisitions", "live_fit_source_file_relations"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0


@pytest.mark.parametrize("response", [
    {"content": {}}, {"content": [None]}, {"content": [{"type": "resource"}]},
    {"content": [{"type": "resource", "resource": {"blob": "AA==", "mimeType": []}}]},
    {"structuredContent": {"files": {}}}, {"structuredContent": {"files": [False]}},
    {"structuredContent": {"files": [{"downloadUrl": []}]}},
])
def test_malformed_delivery_shapes_raise_command_error(response):
    with pytest.raises(CorosCommandError, match="FIT delivery format"):
        _delivery(response, PAIR)


def test_embedded_fit_exact_bytes_provenance_and_idempotence(live):
    commands, calls, data = live
    assert fetch_selected_fit(commands)["sha256"] == hashlib.sha256(data).hexdigest()
    assert fetch_selected_fit(commands)["status"] == "already_downloaded"
    assert commands.fit()["status"] == "already_downloaded"
    assert len(calls) == 1


@pytest.mark.parametrize("damage", ["missing", "tampered", "symlink"])
def test_source_file_relation_rejects_missing_or_tampered_fit(live, damage):
    commands, calls, data = live
    result = fetch_selected_fit(commands)
    path = commands.data_dir / "raw" / (result["sha256"] + ".fit")
    if damage == "tampered":
        path.write_bytes(bytes(len(data)))
    else:
        path.unlink()
        if damage == "symlink":
            other = path.with_suffix(".other")
            other.touch(mode=0o600)
            other.write_bytes(data)
            path.symlink_to(other)
    assert commands.fit()["status"] == "available"
    if damage == "missing":
        assert fetch_selected_fit(commands)["status"] == "downloaded"
        assert fetch_selected_fit(commands)["status"] == "already_downloaded"
    else:
        with pytest.raises(CorosCommandError, match="could not be verified"):
            fetch_selected_fit(commands)
    assert len(calls) == 3
    with commands.store.connection() as db:
        assert db.execute("SELECT count(*) FROM live_fit_acquisitions").fetchone()[0] == 1


def test_approved_url_delivery_completes_with_matching_identity(live, monkeypatch):
    import httpx
    from test_download_security import public_resolver

    from coaching.downloads import download_fit

    commands, _, data = live
    url = "https://files.example.test/synthetic.fit"
    commands.invoke = lambda _: {"structuredContent": {**PAIR, "files": [
        {"downloadUrl": url, "labelId": PAIR["labelId"]},
    ]}}
    requested = []

    def respond(request):
        requested.append(str(request.url))
        return httpx.Response(200, content=data)

    def offline_download(value, path, hosts, **options):
        return download_fit(value, path, hosts, resolver=public_resolver,
                            test_transport=httpx.MockTransport(respond), **options)

    monkeypatch.setattr("coaching.coros_fit.download_fit", offline_download)
    options = {"direct": False, "allowed_hosts": {"files.example.test"}}
    result = fetch_selected_fit(commands, **options)
    assert result["status"] == "downloaded" and result["sha256"] == hashlib.sha256(data).hexdigest()
    assert fetch_selected_fit(commands, **options)["status"] == "already_downloaded"
    assert requested == [url]
    with commands.store.connection() as db:
        row = db.execute("SELECT tool, delivery FROM live_fit_acquisitions").fetchone()
        assert tuple(row) == ("queryActivityFitFileDownloadUrls", "url")


@pytest.mark.parametrize("invalid", [None, "origin", "path", "size"])
def test_live_completion_respects_preexisting_original_metadata(live, invalid):
    commands, _, data = live
    digest = hashlib.sha256(data).hexdigest()
    name = f"{digest}.fit"
    path = commands.data_dir / "raw" / name
    path.touch(mode=0o600)
    path.write_bytes(data)
    assert commands.store.store_original_file(
        digest, "raw/unrelated.fit" if invalid == "path" else f"raw/{name}",
        "unknown" if invalid == "origin" else "local_fit", len(data) + (invalid == "size"),
        "local-parser-version",
    )
    with commands.store.connection() as db:
        before = db.execute("SELECT * FROM original_files").fetchone()
    if invalid:
        with pytest.raises(CorosCommandError, match="could not be verified"):
            fetch_selected_fit(commands)
    else:
        assert fetch_selected_fit(commands)["status"] == "downloaded"
        assert fetch_selected_fit(commands)["status"] == "already_downloaded"
    with commands.store.connection() as db:
        assert db.execute("SELECT * FROM original_files").fetchone() == before
        for table in ("live_fit_acquisitions", "live_fit_source_file_relations"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == (not invalid)


def test_corrupt_fit_footer_cannot_complete(live):
    commands, _, data = live
    corrupt = data[:-1] + bytes([data[-1] ^ 1])
    commands.invoke = lambda _: embedded_fit(corrupt)
    with pytest.raises(DownloadError, match="not a readable FIT"):
        fetch_selected_fit(commands)
    with commands.store.connection() as db:
        assert db.execute("SELECT count(*) FROM live_fit_source_file_relations").fetchone()[0] == 0


def test_relation_commit_failure_leaves_no_false_completion(live):
    commands, calls, data = live
    with commands.store.connection() as db:
        db.execute("""CREATE TRIGGER fail_relation BEFORE INSERT ON live_fit_source_file_relations
                      BEGIN SELECT RAISE(ABORT, 'private test value'); END""")
    with pytest.raises(CorosCommandError, match="could not be verified") as exc:
        fetch_selected_fit(commands)
    assert "private test value" not in str(exc.value)
    with commands.store.connection() as db:
        for table in ("original_files", "live_fit_acquisitions", "live_fit_source_file_relations"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        db.execute("DROP TRIGGER fail_relation")
    path = commands.data_dir / "raw" / (hashlib.sha256(data).hexdigest() + ".fit")
    assert path.read_bytes() == data
    assert commands.fit()["status"] == "available"
    assert fetch_selected_fit(commands)["status"] == "downloaded"
    assert len(calls) == 3


def test_retained_quarantine_blocks_live_completion_even_after_success(live):
    commands, calls, _ = live
    assert fetch_selected_fit(commands)["status"] == "downloaded"
    commands.store.set_state("coros:fit:synthetic:100", {"status": "downloaded"})
    commands.store.upsert_source(
        "coros", "synthetic", {"labelId": "synthetic", "sportType": 200}, sport="200",
    )
    with pytest.raises(CorosCommandError, match="could not be verified"):
        fetch_selected_fit(commands)
    assert len(calls) == 1
    assert commands.fit()["status"] == "available"


def test_live_relation_cannot_reference_another_source_acquisition(live):
    commands, _, _ = live
    digest = fetch_selected_fit(commands)["sha256"]
    other = commands.store.upsert_source(
        "coros", "other", {"labelId": "other", "sportType": 100}, sport="100",
    )
    with commands.store.connection() as db:
        acquisition_id = db.execute("SELECT id FROM live_fit_acquisitions").fetchone()[0]
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute(
                "INSERT INTO live_fit_source_file_relations VALUES (?, ?, ?)",
                (other, digest, acquisition_id),
            )
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("UPDATE live_fit_acquisitions SET parser_version='invalid'")
