"""Bounded offline inventory of synthetic local records."""

import json
import socket

import pytest

from coaching.cli import _inventory_distance, main
from coaching.storage import Store


@pytest.fixture
def inventory(tmp_path, monkeypatch, capsys):
    def no_network(*args, **kwargs):
        pytest.fail("inventory must not connect to the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket.socket, "connect_ex", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setenv("COACHING_CONFIG_PATH", str(tmp_path / "config.toml"))
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(tmp_path / "secrets.toml"))
    monkeypatch.setenv("COACHING_TIMEZONE", "America/Los_Angeles")
    data = tmp_path / "data"

    def run(group, *args):
        assert main(["--data-dir", str(data), group, "list", *args]) == 0
        captured = capsys.readouterr()
        assert not captured.err
        return captured.out

    return Store(data / "coaching.sqlite3"), run


@pytest.mark.parametrize("group", ["activities", "sources", "files"])
def test_empty_inventory(inventory, group):
    _, run = inventory
    assert json.loads(run(group, "--json")) == []
    assert run(group).startswith("No ")
    assert json.loads(run(group, "--offset", str(2**63), "--json")) == []


@pytest.mark.parametrize("group", ["activities", "sources", "files"])
@pytest.mark.parametrize("option", [("--limit", "0"), ("--limit", "101"), ("--offset", "-1")])
def test_invalid_inventory_bounds(tmp_path, group, option):
    data = tmp_path / "data"
    with pytest.raises(SystemExit) as exc:
        main(["--data-dir", str(data), group, "list", *option])
    assert exc.value.code == 2
    assert not data.exists()


@pytest.mark.parametrize(
    ("group", "key"),
    [("activities", "activity_id"), ("sources", "source_record_id"), ("files", "sha256")],
)
def test_inventory_pages(inventory, group, key):
    store, run = inventory
    store.migrate()
    expected = []
    for index in range(102, 0, -1):
        if group == "activities":
            expected.append(store.create_activity("run", None, None))
        elif group == "sources":
            expected.append(store.upsert_source("strava", str(index), {}))
        else:
            sha256 = f"{index:064x}"
            assert store.store_original_file(sha256, f"raw/{index}", "local_fit", index, None)
            expected.append(sha256)
    expected.sort()

    def keys(*args):
        return [row[key] for row in json.loads(run(group, "--json", *args))]

    assert keys() == expected[:20]
    assert keys("--limit", "100", "--offset", "1") == expected[1:101]
    assert keys("--limit", "1", "--offset", "101") == expected[-1:]
    assert keys("--offset", "102") == []
    list_rows = getattr(store, f"list_{group}")
    for invalid in ({"limit": 0}, {"limit": 101}, {"offset": -1}):
        with pytest.raises(ValueError):
            list_rows(**invalid)


def test_inventory_privacy_provenance_and_authoritative_links(inventory):
    store, run = inventory
    store.migrate()
    utc = "2025-01-02T02:30:00Z"
    activity = store.create_activity("run", utc, 5123.25)
    other = store.create_activity("run", None, None)
    raw = {
        "name": "PRIVATE-NAME",
        "latlng": "PRIVATE-GPS",
        "token": "PRIVATE-TOKEN",
        "url": "https://example.invalid/PRIVATE-SIGNED-URL",
    }
    linked = store.upsert_source(
        "strava", "PRIVATE-EXTERNAL-ID", raw, sport="Run", started_at_utc=utc, distance_m=5123.25
    )
    unlinked = store.upsert_source("coros", "PRIVATE-COROS-ID", raw)
    digest = "a" * 64
    assert store.store_original_file(digest, "raw/PRIVATE-PATH.fit", "local_fit", 123, "fitdecode")
    with store.connection() as db:
        # Seed a pre-existing link for the inventory compatibility test.
        db.execute("INSERT INTO source_links VALUES (?, ?, ?)",
                   (linked, activity, utc.replace("Z", "+00:00")))
        # The obsolete column is both wrong for a linked row and populated for an unlinked row.
        db.execute("UPDATE source_records SET activity_id = ?", (other,))
        db.execute("UPDATE original_files SET acquired_at = ?", (utc,))
        db.execute(
            "UPDATE activities SET explicit_link_key = 'PRIVATE-LINK-KEY' WHERE id = ?", (activity,)
        )

    output = {}
    for group in ("activities", "sources", "files"):
        text = run(group)
        encoded = run(group, "--json")
        assert "2025-01-01 18:30:00-08:00" in text
        for value in (text, encoded):
            assert "PRIVATE-" not in value
            assert str(store.path) not in value
            assert "raw_json" not in value
            assert "relative_path" not in value
        output[group] = (text, json.loads(encoded))

    activities_text, activities = output["activities"]
    assert activities == [
        {
            "activity_id": activity,
            "sport_class": "run",
            "started_at_utc": utc,
            "distance_m": 5123.25,
        },
        {"activity_id": other, "sport_class": "run", "started_at_utc": None, "distance_m": None},
    ]
    assert f"activity #{activity}" in activities_text
    assert "5,123 m" in activities_text

    sources_text, sources = output["sources"]
    assert [(row["source_record_id"], row["activity_id"]) for row in sources] == [
        (linked, activity),
        (unlinked, None),
    ]
    assert sources[0]["started_at_utc"] == utc
    assert sources[0]["distance_m"] == 5123.25
    assert sources[0]["fetched_at"].endswith("+00:00")
    assert sources[0]["confirmed_at"].endswith("+00:00")
    assert sources[1]["confirmed_at"] is None
    assert f"linked to activity #{activity}" in sources_text
    assert f"source #{unlinked}" in sources_text and "unlinked" in sources_text

    files_text, files = output["files"]
    assert files == [
        {
            "sha256": digest,
            "source": "local_fit",
            "bytes": 123,
            "acquired_at": utc,
            "parser_version": "fitdecode",
        }
    ]
    assert digest in files_text and "local_fit" in files_text
    assert "123 bytes" in files_text and "parser: fitdecode" in files_text


@pytest.mark.parametrize("value", [None, True, False, "bad", float("nan"), float("inf"), -1])
def test_invalid_inventory_distance(value):
    assert _inventory_distance(value) == "—"


def test_inventory_text_escapes_stored_values(inventory):
    store, run = inventory
    store.migrate()
    unsafe = "café\n\x1b[31m\u202e"
    store.create_activity(unsafe, None, None)
    store.upsert_source(unsafe, "synthetic", {}, sport=unsafe)
    assert store.store_original_file(unsafe, "raw/synthetic", unsafe, 1, unsafe)
    with store.connection() as db:
        db.execute("UPDATE activities SET distance_m = 'not a distance'")
        db.execute("UPDATE source_records SET distance_m = 'not a distance'")

    escaped = r"café\u000a\u001b[31m\u202e"
    for group, occurrences in (("activities", 1), ("sources", 2), ("files", 3)):
        text = run(group)
        assert len(text.splitlines()) == 2
        assert text.count(escaped) == occurrences
        assert "\x1b" not in text and "\u202e" not in text
        if group != "files":
            assert text.splitlines()[1].endswith("—" if group == "activities" else "—  unlinked")
