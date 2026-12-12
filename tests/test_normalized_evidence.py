import io
import json
import sqlite3
import struct
from hashlib import sha256

import fitdecode
import pytest
from test_storage_safety import _fit_crc

from coaching import evidence_service, normalized_evidence
from coaching.evidence_service import EvidenceError, build_evidence
from coaching.normalized_evidence import normalize_strava
from coaching.storage import Store
from coaching.strava_snapshots import append_fetch, current_strava_snapshot, metadata_bindings

START = "2025-01-01T00:00:00+00:00"


def stream(values, **metadata):
    return {"data": values, "series_type": "time", "original_size": len(values), **metadata}


def payloads():
    summary = {"id": 123, "sport_type": "Ride", "start_date": START, "elapsed_time": 30,
               "moving_time": 10, "distance": 60, "trainer": False}
    streams = {
        "time": stream([4, 5, 6, 7, 8, 24, 25]),
        "moving": stream([True, True, False, False, False, True, True]),
        "heartrate": stream([110, 120, 130, None, 125, 120, 121]),
        "distance": stream([2, 4, 5, 5, 6, 20, 25]),
    }
    return summary, dict(summary), streams


def normalize(summary, detail, streams):
    return normalize_strava(summary, detail, streams, start=START, elapsed=30)


def test_strava_offsets_pauses_and_gaps():
    report = normalize(*payloads())
    assert report["matching"]["time_s"] == [4, 5, 6, 7, 8, 24, 25]
    assert report["matching"]["end_utc"] == "2025-01-01T00:00:30+00:00"
    assert report["matching"]["state_intervals"] == [
        [0, 4, "unknown"], [4, 5, "active"], [5, 6, "unknown"], [6, 8, "paused"],
        [8, 24, "unknown"], [24, 25, "active"], [25, 30, "unknown"],
    ]
    assert report["gaps"]["time"] == [[0, 4, "unobserved"], [8, 24, "unobserved"],
                                   [25, 30, "unobserved"]]
    assert report["coverage"]["hr"] == {
        "valid_samples": 6, "observed_seconds": 3, "active_seconds": 2,
    }


@pytest.mark.parametrize("metadata", [
    {"type": "distance"}, {"units": "rpm"}, {"series_type": "distance"},
    {"resolution": "low"}, {"original_size": 100}, {"original_size": True},
    {"series_type": None},
])
def test_equal_length_does_not_override_incompatible_stream_metadata(metadata):
    summary, detail, streams = payloads()
    streams["heartrate"].update(metadata)
    assert normalize(summary, detail, streams)["matching"]["hr_series_bpm"] is None


def test_downsampled_or_invalid_values_do_not_form_matching_series():
    summary, detail, streams = payloads()
    for candidate in streams.values():
        candidate.update(original_size=10, resolution="high")
    report = normalize(summary, detail, streams)
    assert report["matching"]["time_s"][0] == 4
    assert report["matching"]["distance_series_m"] is None
    summary, detail, streams = payloads()
    streams["distance"]["data"][4] = 0
    streams["heartrate"]["data"][:3] = [True, float("inf"), -1]
    streams["moving"]["data"][0] = 1
    report = normalize(summary, detail, streams)
    assert report["matching"]["distance_series_m"] is None
    assert report["matching"]["hr_series_bpm"][:3] == [None] * 3
    assert {"distance_reset", "invalid_heartrate_samples", "invalid_moving_samples"} <= set(
        report["limitations"]
    )


@pytest.mark.parametrize(("sport", "expected"), [
    ("Ride", "outdoor"), ("VirtualRide", "virtual"), ("EBikeRide", "ebike"),
    (None, "unknown"),
])
def test_strava_subtype_is_explicit(sport, expected):
    summary, detail, streams = payloads()
    summary["sport_type"] = detail["sport_type"] = sport
    assert normalize(summary, detail, streams)["matching"]["subtype"] == expected


@pytest.fixture
def store(tmp_path):
    instance = Store(tmp_path / "test.db")
    instance.migrate()
    return instance


def snapshot(store, source_id, summary, detail, streams):
    with store.connection() as db:
        parts = (("summary", summary), ("detail", detail), ("streams", streams))
        for role, data in parts:
            acq = store.record_acquisition(
                source_id, role, data, matching_inputs={}, parser_version="test-parser",
                normalizer_version="raw-only", promote=role == "summary", connection=db,
            )
            append_fetch(db, source_id, role, acq.acquisition_id, "123", data, START,
                         started_at=START, bindings=metadata_bindings(db, source_id)
                         if role == "streams" else (None, None))
    return current_strava_snapshot(store, source_id)["id"]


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


def definition(local, message, fields):
    return bytes([0x40 | local, 0, 0]) + struct.pack("<HB", message, len(fields)) + bytes(
        item for field in fields for item in field
    )


def workout_fit(*, subtype=7, sport=2, second_session=False, developer_clock=None,
                timer_scenario=None):
    stamp = 1104624000
    u32, u8, enum = (4, 0x86), (1, 0x02), (1, 0x00)
    data = definition(0, 20, [(253, *u32), (5, *u32), (3, *u8)])
    data += definition(1, 21, [(253, *u32), (0, *enum), (1, *enum)])
    data += definition(2, 18, [(2, *u32), (253, *u32), (7, *u32), (8, *u32),
                               (9, *u32), (5, *enum), (6, *enum)])
    elapsed, timer, events = timer_scenario or (28, 14000, [(0, 0), (6, 1), (20, 0), (28, 4)])
    for offset, action in events:
        data += b"\x01" + struct.pack("<IBB", stamp + offset, 0, action)
    offsets = range(elapsed + 1) if elapsed == 30 else (4, 5, 6, 7, 20, 21, 25)
    for offset in offsets:
        data += b"\x00" + struct.pack("<IIB", stamp + offset, offset * 200, 100 + offset)
    if developer_clock is not None:
        # Define developer field 253 as uint32 with the native timestamp name.
        data += definition(4, 207, [(3, *u8)]) + bytes([4, 0])
        data += definition(5, 206, [(0, *u8), (1, *u8), (2, *u8), (3, 10, 7)])
        data += bytes([5, 0, 253, 0x86]) + b"timestamp\x00"
        data += bytes([0x66]) + definition(6, 20, [(253, *u32)])[1:]
        data += bytes([1, 253, 4, 0, 6]) + struct.pack("<II", stamp + 26, stamp + 375)
        if developer_clock == "compressed":
            data += definition(3, 20, [(3, *u8)])
            data += bytes([0xE0 | ((stamp + 27) & 31), 127])
    session = b"\x02" + struct.pack("<IIIIIBB", stamp, stamp + elapsed, elapsed * 1000,
                                     timer, 5000, sport, subtype)
    data += session * (2 if second_session else 1)
    header = struct.pack("<BBHI4s", 14, 0x10, 0x0100, len(data), b".FIT")
    header += struct.pack("<H", _fit_crc(header))
    body = header + data
    return body + struct.pack("<H", _fit_crc(body))


@pytest.mark.parametrize(("subtype", "expected"), [(7, "outdoor"), (58, "virtual"), (28, "ebike"),
                                                   (0, "unknown"), (6, "indoor")])
def test_real_fit_native_fields_and_timer_pauses(subtype, expected):
    report = evidence_service._decode_fit(workout_fit(subtype=subtype))
    matching = report["matching"]
    assert matching["start_utc"] == START
    assert matching["sport"] == "cycling" and matching["subtype"] == expected
    assert matching["time_s"][0] == 4 and matching["distance_series_m"][0] == 8
    assert matching["timer_or_moving_s"] == 14
    assert matching["state_intervals"] == [[0, 6, "active"], [6, 20, "paused"], [20, 28, "active"]]
    assert report["coverage"]["hr"]["active_seconds"] == 7
    assert [7, 20, "unobserved"] in report["gaps"]["time"]


def test_multiple_sessions_do_not_form_a_single_timeline():
    report = evidence_service._decode_fit(workout_fit(second_session=True))
    assert report["matching"]["time_s"] == []
    assert report["matching"]["start_utc"] is None
    assert "multiple_fit_sessions" in report["limitations"]
    assert "insufficient_detailed_evidence" in report["limitations"]


@pytest.fixture
def retained_fit(store):
    label = "synthetic-coros-label"
    source_id = store.upsert_source("coros", label, {"labelId": label, "sportType": 2}, sport="2")
    data = workout_fit()
    digest = sha256(data).hexdigest()
    raw = store.path.parent / "raw"
    raw.mkdir(mode=0o700)
    name = f"{digest}.fit"
    target = raw / name
    target.touch(mode=0o600)
    target.write_bytes(data)
    with store.connection() as db:
        db.execute("""INSERT INTO original_files (sha256, source, relative_path, acquired_at,
                      parser_version, bytes) VALUES (?, 'coros_provided_fit', ?, ?, 'test', ?)""",
                   (digest, f"raw/{name}", START, len(data)))
        db.execute("""INSERT INTO live_fit_acquisitions VALUES
                      (1, ?, ?, ?, '2', ?, 'test', 'downloadActivityFitFiles', 'blob', ?, ?)""",
                   (source_id, digest, label, START, digest, "not-a-build-input"))
        db.execute("INSERT INTO live_fit_source_file_relations VALUES (?, ?, 1)",
                   (source_id, digest))
    return source_id, label, target, data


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


def test_fit_timer_conflict_keeps_observed_coverage_only():
    report = evidence_service._decode_fit(workout_fit(timer_scenario=(30, 2000, [(0, 0)])))
    assert report["matching"]["timer_or_moving_s"] == 2
    assert report["source_state_intervals"] == [[0, 30, "active"]]
    assert report["matching"]["state_intervals"] == [[0, 30, "unknown"]]
    assert report["coverage"]["hr"]["observed_seconds"] == 30
    assert report["coverage"]["hr"]["active_seconds"] == 0
    assert "fit_timer_duration_conflict" in report["limitations"]


def test_strava_moving_time_is_only_checked_as_lower_bound():
    summary, detail, streams = payloads()
    report = normalize(summary, detail, streams)
    assert report["coverage"]["time"]["active_seconds"] == 2
    assert "strava_moving_time_conflict" not in report["limitations"]
    detail["moving_time"] = 1
    report = normalize(summary, detail, streams)
    assert report["coverage"]["time"]["active_seconds"] == 0
    assert report["coverage"]["hr"]["observed_seconds"] == 3
    assert "strava_moving_time_conflict" in report["limitations"]


@pytest.mark.parametrize(("timer_ms", "conflict"), [(29000, True), (3002, True), (3001, False)])
def test_fit_pauses_bound_the_maximum_timer_duration(timer_ms, conflict):
    events = [(0, 0), (2, 1), (29, 0)]
    report = evidence_service._decode_fit(workout_fit(timer_scenario=(30, timer_ms, events)))
    states = [[0, 2, "active"], [2, 29, "paused"], [29, 30, "active"]]
    assert report["source_state_intervals"] == states
    assert report["matching"]["state_intervals"] == ([[0, 30, "unknown"]] if conflict else states)
    assert report["coverage"]["hr"]["observed_seconds"] == 30
    assert report["coverage"]["hr"]["active_seconds"] == (0 if conflict else 3)
    assert ("fit_timer_duration_conflict" in report["limitations"]) is conflict


def test_fit_unknown_interval_can_account_for_more_timer_time():
    events = [(-1, 0), (3, 0), (5, 1)]
    report = evidence_service._decode_fit(workout_fit(timer_scenario=(30, 4000, events)))
    assert report["matching"]["state_intervals"] == [
        [0, 3, "unknown"], [3, 5, "active"], [5, 30, "paused"],
    ]
    assert report["coverage"]["hr"]["active_seconds"] == 2
    assert "fit_timer_events_outside_session" in report["limitations"]
    assert "fit_timer_duration_conflict" not in report["limitations"]


@pytest.mark.parametrize(("moving_total", "conflict"), [(29, True), (2, False)])
def test_strava_pauses_bound_moving_time_but_unknown_can_contribute(moving_total, conflict):
    summary, detail, streams = payloads()
    detail["moving_time"] = moving_total
    streams.update(time=stream(list(range(31))), moving=stream([True, True] + [False] * 29),
                   heartrate=stream([120] * 31), distance=stream(list(range(31))))
    report = normalize(summary, detail, streams)
    states = [[0, 1, "active"], [1, 2, "unknown"], [2, 30, "paused"]]
    assert report["source_state_intervals"] == states
    assert report["matching"]["state_intervals"] == ([[0, 30, "unknown"]] if conflict else states)
    assert report["coverage"]["hr"]["observed_seconds"] == 30
    assert report["coverage"]["hr"]["active_seconds"] == (0 if conflict else 1)
    assert ("strava_moving_time_conflict" in report["limitations"]) is conflict


@pytest.mark.parametrize(("sport", "subtype"), [(21, 0), (21, 28), (21, 47), (2, 28), (2, 47)])
def test_fit_native_ebike_sport_or_cycling_subtype(sport, subtype):
    matching = evidence_service._decode_fit(workout_fit(sport=sport, subtype=subtype))["matching"]
    assert (matching["sport"], matching["subtype"]) == ("cycling", "ebike")


@pytest.mark.parametrize(("sport", "subtype", "expected"), [
    (1, 1, "indoor"), (1, 6, "unknown"), (2, 1, "unknown"), (2, 45, "unknown"),
    (2, 6, "indoor"), (2, 58, "virtual"), (1, 3, "outdoor"),
])
def test_fit_subtype_requires_compatible_native_sport(sport, subtype, expected):
    report = evidence_service._decode_fit(workout_fit(sport=sport, subtype=subtype))
    assert report["matching"]["subtype"] == expected


def test_strava_generic_ride_without_trainer_is_unknown():
    summary, detail, streams = payloads()
    del summary["trainer"], detail["trainer"]
    assert normalize(summary, detail, streams)["matching"]["subtype"] == "unknown"
    detail["trainer"] = True
    assert normalize(summary, detail, streams)["matching"]["subtype"] == "indoor"


@pytest.mark.parametrize("removed", ["time", "heartrate", "both"])
def test_strava_full_index_requires_original_size_on_both_streams(removed):
    summary, detail, streams = payloads()
    for key in ("time", "heartrate"):
        if removed in (key, "both"):
            del streams[key]["original_size"]
    report = normalize(summary, detail, streams)
    assert report["matching"]["time_s"][0] == 4
    assert report["matching"]["hr_series_bpm"] is None
    assert "unaligned_heartrate_stream" in report["limitations"]


def test_developer_timestamp_cannot_replace_native_or_seed_compressed_evidence():
    native = evidence_service._decode_fit(workout_fit(developer_clock="native"))
    assert native["matching"]["time_s"][-1] == 26
    contaminated = workout_fit(developer_clock="compressed")
    with fitdecode.FitReader(io.BytesIO(contaminated)) as reader:
        reconstructed = [field.raw_value for frame in reader
                         if isinstance(frame, fitdecode.records.FitDataMessage)
                         and frame.time_offset is not None for field in frame.fields
                         if field.name == "timestamp"]
    assert reconstructed == [1104624000 + 379]  # Not the intended native offset of 27.
    with pytest.raises(EvidenceError, match="Unsupported compressed FIT evidence timestamp"):
        evidence_service._decode_fit(contaminated)


def test_budgets_fail_instead_of_truncating(monkeypatch):
    monkeypatch.setattr(evidence_service, "MAX_FIT_FRAMES", 2)
    with pytest.raises(EvidenceError, match="frame budget"):
        evidence_service._decode_fit(workout_fit())
    monkeypatch.setattr(normalized_evidence, "MAX_POINTS", 2)
    with pytest.raises(EvidenceError, match="sample budget"):
        normalize(*payloads())
