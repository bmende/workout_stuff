import hashlib
import json
import sqlite3

import pytest

from coaching import storage


@pytest.fixture
def store(tmp_path):
    store = storage.Store(tmp_path / "acquisitions.sqlite3")
    store.migrate()
    return store


def _legacy_store(tmp_path, monkeypatch):
    store = storage.Store(tmp_path / "legacy.sqlite3")
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 1)
        store.migrate()
    return store


def _versions(store, component):
    with store.connection() as db:
        return [dict(row) for row in db.execute(
            "SELECT * FROM component_acquisitions WHERE component=? ORDER BY id", (component,)
        )]


def _current(store, source_id):
    with store.connection() as db:
        return dict(db.execute(
            "SELECT component, acquisition_id FROM current_components WHERE source_record_id=?",
            (source_id,),
        ))


def test_acquisition_migrates_legacy_evidence(tmp_path, monkeypatch):
    store = _legacy_store(tmp_path, monkeypatch)
    raw = '{ "sportType": 100, "labelId": "synthetic" }'
    with store.connection() as db:
        db.execute("INSERT INTO activities(id, created_at) VALUES (10, 'original')")
        db.execute(
            "INSERT INTO source_records VALUES (42, 10, 'coros', 'synthetic', '100', "
            "NULL, NULL, ?, 'original')", (raw,),
        )
        db.execute("INSERT INTO source_links VALUES (42, 10, 'original')")
    store.migrate()
    (legacy,) = _versions(store, "legacy_summary")
    assert legacy["source_record_id"] == 42
    assert legacy["status"] == "evidence_only"
    assert legacy["raw_json"] == raw
    assert legacy["raw_sha256"] == hashlib.sha256(raw.encode()).hexdigest()
    assert legacy["fetched_at"] == "original"
    assert json.loads(legacy["evidence_json"]) == {"sport": "100"}
    assert _current(store, 42) == {"legacy_summary": legacy["id"]}
    with store.connection() as db:
        assert tuple(db.execute("SELECT * FROM source_links").fetchone()) == (42, 10, "original")
        assert db.execute("SELECT raw_json FROM source_records").fetchone()[0] == raw
    store.migrate()
    assert _versions(store, "legacy_summary") == [legacy]
    assert store.upsert_source("coros", "synthetic", {"labelId": "synthetic", "sportType": 200},
                               sport="200") == 42
    assert _current(store, 42) == {"legacy_summary": legacy["id"]}
    assert _versions(store, "summary")[0]["status"] == "quarantined"


@pytest.mark.parametrize(("raw", "sport", "observed"), [
    ('{ "labelId": "other", "sportType": 100 }', "100", ("other", "100")),
    ('{ "labelId": "synthetic", "sportType": 200 }', "100", ("synthetic", "200")),
    ('{ "labelId": "synthetic", "sportType": "100" }', "100", ("synthetic", None)),
])
def test_acquisition_migration_quarantines_conflicting_legacy_identity(
    tmp_path, monkeypatch, raw, sport, observed,
):
    store = _legacy_store(tmp_path, monkeypatch)
    fetched_at = "2025-01-01T01:23:45-05:00"
    good_raw = '{ "labelId": "good", "sportType": 100 }'
    with store.connection() as db:
        db.executemany(
            "INSERT INTO source_records VALUES (?, NULL, 'coros', ?, ?, NULL, NULL, ?, ?)",
            [(42, "synthetic", sport, raw, fetched_at), (43, "good", "100", good_raw, fetched_at)],
        )
    store.migrate()
    bad, good = _versions(store, "legacy_summary")
    assert bad["status"] == "quarantined"
    assert bad["raw_json"] == raw
    assert bad["raw_sha256"] == hashlib.sha256(raw.encode()).hexdigest()
    assert bad["fetched_at"] == fetched_at
    assert _current(store, 42) == {}
    assert good["status"] == "evidence_only"
    assert _current(store, 43) == {"legacy_summary": good["id"]}
    with store.connection() as db:
        assert tuple(db.execute(
            "SELECT label_id, sport_type, outcome FROM coros_identity_observations "
            "WHERE acquisition_id=?", (bad["id"],),
        ).fetchone()) == (*observed, "quarantined")
        assert tuple(db.execute(
            "SELECT raw_json, fetched_at FROM source_records WHERE id=42"
        ).fetchone()) == (raw, fetched_at)
        with pytest.raises(sqlite3.IntegrityError, match="cannot be current"):
            db.execute("INSERT INTO current_components VALUES (42, 'legacy_summary', ?)",
                       (bad["id"],))
    store.migrate()
    assert _versions(store, "legacy_summary") == [bad, good]


def test_schema_two_backfill_failure_rolls_back_ddl_and_version(tmp_path, monkeypatch):
    store = _legacy_store(tmp_path, monkeypatch)

    def fail(db):
        db.execute("INSERT INTO missing_table VALUES (1)")

    with monkeypatch.context() as failing:
        failing.setattr(storage, "backfill_legacy", fail)
        with pytest.raises(sqlite3.OperationalError):
            store.migrate()
    with store.connection() as db:
        assert db.execute("SELECT MAX(version) FROM schema_migrations").fetchone()[0] == 1
        assert db.execute(
            "SELECT name FROM sqlite_master WHERE name='component_acquisitions'"
        ).fetchone() is None
    store.migrate()
    assert _versions(store, "legacy_summary") == []


def test_compatibility_summary_preserves_versions_and_current_detail(store, monkeypatch):
    clock = iter(["2025-01-01T00:00:00Z", "2025-01-02T00:00:00Z", "2025-01-03T00:00:00Z"])
    monkeypatch.setattr(storage, "utc_now", lambda: next(clock))
    payload = {"title": "synthetic", "gps": [0], "power": 100}
    source_id = store.upsert_source("strava", "1", payload, sport="Run", distance_m=100)
    detail = store.record_acquisition(
        source_id, "detail", {"synthetic": True}, matching_inputs={"elapsed_seconds": 10},
        fetched_at="2025-01-01T12:00:00Z", parser_version="1", normalizer_version="1",
    )
    assert store.upsert_source("strava", "1", payload, sport="Run", distance_m=100) == source_id
    (original,) = _versions(store, "summary")
    changed = {"title": "rename", "gps": [1], "power": 200}
    store.upsert_source("strava", "1", changed, sport="Run", distance_m=100)
    first, second = _versions(store, "summary")
    assert first == original
    assert first["fetched_at"] == "2025-01-01T00:00:00Z"
    assert first["raw_sha256"] != second["raw_sha256"]
    assert first["matching_fingerprint"] == second["matching_fingerprint"]
    assert _current(store, source_id) == {"summary": second["id"], "detail": detail.acquisition_id}
    with store.connection() as db:
        row = db.execute("SELECT raw_json, fetched_at FROM source_records").fetchone()
        assert row["raw_json"] == json.dumps(changed, sort_keys=True)
        assert row["fetched_at"] == "2025-01-03T00:00:00Z"


def test_versioned_stream_evidence_and_first_provenance(store):
    source_id = store.upsert_source("strava", "1", {})
    fetched = "2025-01-01T00:00:00Z"
    stream = {"sample_count": 3, "covered_seconds": 5, "max_gap_seconds": 2}
    series = {
        "time": {"sha256": "a" * 64, **stream},
        "distance": {"sha256": "b" * 64, **stream},
        "heart_rate": {"sha256": "c" * 64, **stream},
    }

    def record(data, *, normalizer="1", fetched_at=fetched, origin="catalog"):
        return store.record_acquisition(
            source_id, "streams", {"opaque": [1, 2]}, matching_inputs=data,
            parser_version="1", normalizer_version=normalizer,
            provenance={"origin": origin}, fetched_at=fetched_at,
        )

    first = record({"series": series, "started_at_utc": fetched})
    duplicate = record({"series": series, "started_at_utc": "2024-12-31T19:00:00-05:00"},
                       origin="refresh", fetched_at="2025-01-02T00:00:00Z")
    assert first == duplicate
    record({"series": series, "started_at_utc": fetched}, normalizer="2")
    changed = {**series, "heart_rate": {**series["heart_rate"], "covered_seconds": 4}}
    latest = record({"series": changed, "started_at_utc": fetched})
    a, b, c = _versions(store, "streams")
    assert a["fetched_at"] == fetched and json.loads(a["provenance_json"]) == {"origin": "catalog"}
    assert a["raw_sha256"] == b["raw_sha256"] == c["raw_sha256"]
    assert a["matching_fingerprint"] == b["matching_fingerprint"] != c["matching_fingerprint"]
    assert _current(store, source_id)["streams"] == latest.acquisition_id


@pytest.mark.parametrize("inputs", [
    {"title": "not evidence"},
    {"started_at_utc": "2025-01-01"},
    {"distance_m": True},
    {"series": {"gps": {}}},
    {"series": {"time": {"sha256": "a" * 64, "sample_count": 1, "power": 5}}},
    {"series": {"distance": {"sha256": "a" * 64, "sample_count": 1}}},
])
def test_invalid_matching_shapes_fail_without_writing(store, inputs):
    source_id = store.upsert_source("strava", "1", {})
    with pytest.raises(ValueError):
        store.record_acquisition(source_id, "streams", {}, matching_inputs=inputs,
                                 parser_version="1", normalizer_version="1")
    assert _versions(store, "streams") == []


def test_caller_connection_does_not_commit_source_or_acquisitions(store):
    with pytest.raises(RuntimeError), store.connection() as db:
        source_id = store.upsert_source("strava", "1", {}, connection=db)
        store.record_acquisition(source_id, "detail", {}, matching_inputs={},
                                 parser_version="1", normalizer_version="1", connection=db)
        with store.connection() as observer:
            assert observer.execute("SELECT COUNT(*) FROM source_records").fetchone()[0] == 0
        raise RuntimeError("rollback caller transaction")
    assert store.list_sources() == []
    assert _versions(store, "summary") == _versions(store, "detail") == []


def test_conflicting_corroboration_is_quarantined_without_moving_pointers(store):
    original = {"labelId": "synthetic", "sportType": 100}
    source_id = store.upsert_source("coros", "synthetic", original, sport="100", distance_m=50)
    previous = _current(store, source_id)
    store.upsert_source("coros", "synthetic", {**original, "sportType": 200}, sport="200")
    result = store.record_acquisition(
        source_id, "detail", {}, matching_inputs={}, coros_identity=("other-label", 100),
        parser_version="1", normalizer_version="1",
    )
    also_conflicting = store.record_acquisition(
        source_id, "detail", {}, matching_inputs={}, coros_identity=("different-label", 100),
        parser_version="1", normalizer_version="1",
    )
    assert also_conflicting.acquisition_id != result.acquisition_id
    assert result.status == also_conflicting.status == "quarantined"
    assert _current(store, source_id) == previous
    with store.connection() as db:
        source = db.execute("SELECT sport, distance_m, raw_json FROM source_records").fetchone()
        assert tuple(source) == ("100", 50, json.dumps(original, sort_keys=True))
        assert [tuple(row) for row in db.execute(
            "SELECT label_id, sport_type, outcome FROM coros_identity_observations "
            "ORDER BY acquisition_id"
        )] == [("synthetic", "100", "accepted"), ("synthetic", "200", "quarantined"),
               ("other-label", "100", "quarantined"),
               ("different-label", "100", "quarantined")]
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO current_components VALUES (?, 'detail', ?)",
                       (source_id, result.acquisition_id))


@pytest.mark.parametrize(("raw", "evidence"), [
    ({"labelId": "other", "sportType": 100}, {"sport": "100"}),
    ({"labelId": "synthetic", "sportType": 200}, {"sport": "100"}),
    ({"labelId": "other"}, {}),
    ({"sportType": 200}, {}),
    ({}, {"sport": "200"}),
    ({"labelId": None, "sportType": 100}, {}),
    ({"labelId": " ", "sportType": 100}, {}),
    ({"labelId": "synthetic", "sportType": None}, {}),
    ({"labelId": "synthetic", "sportType": "100"}, {}),
    ({"sportType": True}, {}),
    ({"sportType": 100.0}, {}),
])
def test_explicit_coros_corroboration_quarantines_raw_or_evidence_conflicts(store, raw, evidence):
    source_id = store.upsert_source(
        "coros", "synthetic", {"labelId": "synthetic", "sportType": 100}, sport="100",
    )
    options = {
        "coros_identity": ("synthetic", 100), "parser_version": "1", "normalizer_version": "1",
    }
    good = store.record_acquisition(
        source_id, "detail", {"opaque": []}, matching_inputs={}, **options,
    )
    assert good.status == "success"
    previous = _current(store, source_id)
    assert previous["detail"] == good.acquisition_id
    conflict = store.record_acquisition(source_id, "detail", raw, matching_inputs=evidence,
                                        **options)
    assert conflict.status == "quarantined"
    assert _current(store, source_id) == previous
    good_row, conflict_row = _versions(store, "detail")
    assert good_row["status"] == "success"
    assert json.loads(conflict_row["raw_json"]) == raw
    assert json.loads(conflict_row["evidence_json"]) == evidence
    with store.connection() as db:
        assert db.execute(
            "SELECT outcome FROM coros_identity_observations WHERE acquisition_id=?",
            (conflict.acquisition_id,),
        ).fetchone()[0] == "quarantined"
        with pytest.raises(sqlite3.IntegrityError, match="cannot be current"):
            db.execute("UPDATE current_components SET acquisition_id=? WHERE acquisition_id=?",
                       (conflict.acquisition_id, good.acquisition_id))
    assert _current(store, source_id) == previous


@pytest.mark.parametrize(("raw", "evidence_sport"), [
    ({"labelId": "synthetic", "sportType": 100}, "100"),
    ({"sportType": 100}, "0100"),
    ({"opaque": []}, "run"),
    (["opaque"], None),
])
def test_explicit_coros_corroboration_allows_consistent_or_incomparable_evidence(
    store, raw, evidence_sport,
):
    source_id = store.upsert_source("coros", "synthetic", {})
    result = store.record_acquisition(
        source_id, "detail", raw, matching_inputs={"sport": evidence_sport},
        coros_identity=("synthetic", 100), parser_version="1", normalizer_version="1",
    )
    assert result.status == "success"
    assert _current(store, source_id)["detail"] == result.acquisition_id
    with store.connection() as db:
        assert tuple(db.execute(
            "SELECT label_id, sport_type, outcome FROM coros_identity_observations "
            "WHERE acquisition_id=?", (result.acquisition_id,),
        ).fetchone()) == ("synthetic", "100", "accepted")


@pytest.mark.parametrize("recursive_triggers", [False, True])
def test_coros_identity_observations_are_immutable(store, recursive_triggers):
    payload = {"labelId": "synthetic", "sportType": 100}
    source_id = store.upsert_source("coros", "synthetic", payload, sport="100")
    previous = _current(store, source_id)
    acquisition_id = previous["summary"]
    with store.connection() as db:
        db.execute(f"PRAGMA recursive_triggers = {int(recursive_triggers)}")
        for statement in (
            "UPDATE coros_identity_observations SET sport_type='200' WHERE acquisition_id=?",
            "DELETE FROM coros_identity_observations WHERE acquisition_id=?",
            "INSERT OR REPLACE INTO coros_identity_observations VALUES (?, 'synthetic', '200', "
            "'accepted')",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="identity observation is immutable"):
                db.execute(statement, (acquisition_id,))
        assert tuple(db.execute("SELECT * FROM coros_identity_observations").fetchone()) == (
            acquisition_id, "synthetic", "100", "accepted",
        )
    # Idempotent re-observation still works; the original observation guards future writes.
    store.upsert_source("coros", "synthetic", payload, sport="100")
    store.upsert_source("coros", "synthetic", {**payload, "sportType": 200}, sport="200")
    assert [row["status"] for row in _versions(store, "summary")] == ["success", "quarantined"]
    assert _current(store, source_id) == previous


def test_success_is_immutable_and_pointer_checks_source_and_component(store):
    source_id = store.upsert_source("strava", "1", {})
    another = store.upsert_source("strava", "2", {})
    acquisition = _current(store, source_id)["summary"]
    with store.connection() as db:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("UPDATE component_acquisitions SET raw_json='[]' WHERE id=?", (acquisition,))
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("DELETE FROM component_acquisitions WHERE id=?", (acquisition,))
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute(
                "INSERT OR REPLACE INTO component_acquisitions "
                "SELECT * FROM component_acquisitions WHERE id=?", (acquisition,),
            )
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("INSERT INTO current_components VALUES (?, 'detail', ?)",
                       (source_id, acquisition))
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("UPDATE current_components SET acquisition_id=? WHERE source_record_id=?",
                       (acquisition, another))
