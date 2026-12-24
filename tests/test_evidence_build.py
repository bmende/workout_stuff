import json
import sqlite3

import pytest
from _evidence_support import START, payloads, snapshot, stream
from _evidence_support import retained_fit as retained_fit
from _evidence_support import store as store

from coaching import evidence_service, normalized_evidence
from coaching.evidence_service import EvidenceError, build_evidence
from coaching.strava_snapshots import append_fetch, metadata_bindings


def test_exact_versions_and_semantic_fingerprints(store, monkeypatch):
    source_id = store.upsert_source("strava", "123", {})
    other_id = store.upsert_source("strava", "456", {})
    summary, detail, streams = payloads()
    first_id = snapshot(store, source_id, summary, detail, streams)
    first = build_evidence(store, source_id, strava_snapshot_id=first_id)
    with pytest.raises(EvidenceError, match="unavailable"):
        build_evidence(store, other_id, strava_snapshot_id=first_id)
    summary["name"] = detail["name"] = "ignored title"
    streams.update(watts=stream([50]), latlng=stream([[1, 2]]))
    second_id = snapshot(store, source_id, summary, detail, streams)
    second = build_evidence(store, source_id, strava_snapshot_id=second_id)
    assert (second.id != first.id) and (second.fingerprint == first.fingerprint)
    streams["heartrate"]["data"][0] += 2
    third_id = snapshot(store, source_id, summary, detail, streams)
    third = build_evidence(store, source_id, strava_snapshot_id=third_id)
    assert third.fingerprint != second.fingerprint
    assert build_evidence(store, source_id, strava_snapshot_id=first_id) == first
    monkeypatch.setattr(evidence_service, "RULES_VERSION", "test-rules-v2")
    monkeypatch.setattr(normalized_evidence, "RULES_VERSION", "test-rules-v2")
    rebuilt = build_evidence(store, source_id, strava_snapshot_id=first_id)
    assert rebuilt.id != first.id and rebuilt.fingerprint == first.fingerprint
    assert build_evidence(store, source_id, strava_snapshot_id=first_id) == rebuilt
    assert "ignored title" not in repr(second)
    with store.connection() as db:
        row = db.execute("SELECT * FROM normalized_evidence_versions WHERE id=?", (first.id,)
                         ).fetchone()
        assert json.loads(row["context_json"])["fetches"]["streams"]["acquisition_id"] > 0
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE normalized_evidence_versions SET source_id=?", (other_id,))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("DELETE FROM normalized_evidence_versions")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("""INSERT OR REPLACE INTO normalized_evidence_versions
                          SELECT id, source_id, strava_snapshot_id, coros_fit_acquisition_id,
                              parser_version, rules_version, matching_fingerprint, evidence_json,
                              context_json FROM normalized_evidence_versions WHERE id=?""",
                       (first.id,))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("""INSERT INTO normalized_evidence_versions
                          SELECT 100, ?, strava_snapshot_id, coros_fit_acquisition_id,
                              parser_version, 'wrong-source', matching_fingerprint, evidence_json,
                              context_json FROM normalized_evidence_versions WHERE id=?""",
                       (other_id, first.id))


@pytest.mark.parametrize('retained_fit', ['strict-fit-v1/fitdecode==0.0.0'], indirect=True)
def test_verified_fit_build_rejects_unknown_recorded_parser(store, retained_fit):
    source_id, _, _, _ = retained_fit
    with pytest.raises(EvidenceError, match='parser_version_mismatch'):
        build_evidence(store, source_id, coros_fit_acquisition_id=1)
    with store.connection() as db:
        assert not db.execute('SELECT 1 FROM normalized_evidence_versions').fetchone()


def test_verified_fit_build_rejects_tamper_even_on_rebuild(store, retained_fit):
    source_id, label, target, data = retained_fit
    first = build_evidence(store, source_id, coros_fit_acquisition_id=1)
    assert build_evidence(store, source_id, coros_fit_acquisition_id=1) == first
    assert target.read_bytes() == data
    assert label not in repr(first) and target.name not in repr(first)
    target.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    with pytest.raises(EvidenceError, match="could not be verified"):
        build_evidence(store, source_id, coros_fit_acquisition_id=1)
    target.unlink()
    other = target.parent / "other.fit"
    other.touch(mode=0o600)
    other.write_bytes(data)
    target.symlink_to(other)
    with pytest.raises(EvidenceError, match="could not be verified"):
        build_evidence(store, source_id, coros_fit_acquisition_id=1)
    with store.connection() as db:
        assert db.execute("SELECT count(*) FROM normalized_evidence_versions").fetchone()[0] == 1


@pytest.mark.parametrize("conflict", ["current", "quarantined", "legacy", "bounded"])
def test_coro_fit_checks_current_and_retained_identity_on_rebuild(store, retained_fit, conflict):
    source, label, _, _ = retained_fit
    first = build_evidence(store, source, coros_fit_acquisition_id=1)
    store.upsert_source("coros", label, {"labelId": label, "sportType": 2, "title": "refresh"},
                        sport="2")
    assert build_evidence(store, source, coros_fit_acquisition_id=1) == first
    if conflict == "quarantined":
        store.upsert_source("coros", label, {"labelId": label, "sportType": 3}, sport="3")
    else:
        with store.connection() as db:
            if conflict == "current":
                db.execute("UPDATE source_records SET sport='3' WHERE id=?", (source,))
            else:
                codes = [3] if conflict == "legacy" else range(100, 201)
                db.executemany("INSERT INTO state VALUES (?, '{}', ?)",
                               [(f"coros:fit:{label}:{code}", START) for code in codes])
    with pytest.raises(EvidenceError, match="could not be verified"):
        build_evidence(store, source, coros_fit_acquisition_id=1)
    with store.connection() as db:
        assert db.execute("SELECT count(*) FROM normalized_evidence_versions").fetchone()[0] == 1


@pytest.mark.parametrize("mismatch", ["day", "generation", "role"])
def test_snapshot_bindings_rechecked_at_build(store, mismatch):
    source = store.upsert_source("strava", "123", {})
    summary, detail, streams = payloads()
    first = snapshot(store, source, summary, detail, streams)
    with store.connection() as db:
        old = db.execute("SELECT * FROM strava_coherent_snapshots WHERE id=?", (first,)).fetchone()
        for index, start in enumerate((START, START.replace("01T", "02T"), START)):
            for role, data in (("summary", summary), ("detail", detail)):
                data["start_date"] = start
                result = store.record_acquisition(
                    source, role, data, matching_inputs={}, parser_version="test-parser",
                    normalizer_version="raw-only", promote=role == "summary", connection=db,
                )
                append_fetch(db, source, role, result.acquisition_id, "123", data, START,
                             started_at=start)
            keys = tuple(row["id"] for row in metadata_bindings(db, source))
            if start != START and mismatch == "day":
                break
            if index == 0:
                fresh = db.execute(
                    """SELECT id FROM strava_coherent_snapshots
                       WHERE summary_fetch_id=? AND detail_fetch_id=? AND streams_fetch_id=?""",
                    (*keys, old["streams_fetch_id"]),
                ).fetchone()[0]
    assert build_evidence(store, source, strava_snapshot_id=fresh).fingerprint == build_evidence(
        store, source, strava_snapshot_id=first
    ).fingerprint
    if mismatch == "role":
        keys = keys[::-1]
    with store.connection() as db:
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("""INSERT INTO strava_coherent_snapshots
                      (id, source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id,
                       input_fingerprint) VALUES (100, ?, ?, ?, ?, 'synthetic')""",
                   (source, *keys, old["streams_fetch_id"]))
    with pytest.raises(EvidenceError, match="different metadata anchors|unavailable"):
        build_evidence(store, source, strava_snapshot_id=100)
