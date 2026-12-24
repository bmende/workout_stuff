import json

import pytest
from _strava_queue_support import local as local
from _strava_queue_support import rows, run, summary

from coaching.coros_history import persist_history
from coaching.match_output import show
from coaching.match_service import _input, assess

START = "2025-01-01T01:00:00+00:00"
END = "2025-01-01T01:02:00+00:00"


def test_discovery_appends_timing_and_matching_uses_it_without_streams(local):
    store, _, client = local
    payload = {**summary(1), "start_date": "2025-01-01T03:00:00+02:00",
               "elapsed_time": 120, "moving_time": 90, "distance": 400}
    source = store.upsert_source("strava", "1", payload, sport="Run",
                                 started_at_utc=START, distance_m=400)
    [old] = rows(store, "SELECT * FROM component_acquisitions")
    request = client([payload])
    assert run(request, store, max_requests=1)["coverage"]["state"] == "ended"
    assert [call[1] for call in request.http.calls] == ["activities"]
    assert rows(store, "SELECT * FROM component_acquisitions ORDER BY id")[0] == old
    with store.connection() as db:
        versions = db.execute(
            """SELECT id, parser_version, normalizer_version, raw_sha256, raw_json, evidence_json,
                      provenance_json FROM component_acquisitions ORDER BY id"""
        ).fetchall()
        previous, current = versions
        assert previous["parser_version"] == "projected-summary-v1"
        assert current["parser_version"] == current["normalizer_version"] == (
            "strava-projected-summary-v2"
        )
        assert current["raw_sha256"] == previous["raw_sha256"]
        assert json.loads(current["raw_json"]) == payload
        assert json.loads(current["evidence_json"]) == {
            "sport": "Run", "distance_m": 400, "started_at_utc": START,
            "elapsed_seconds": 120, "ended_at_utc": END,
        }
        assert json.loads(current["provenance_json"])["ended_at_utc"] == (
            "derived_from_start_date_plus_elapsed_time"
        )
        selected = _input(db, source, "strava")
        assert selected.summary == current["id"]
        assert selected.data["timer_or_moving_s"] is None

    # Supply explicit comparison metadata, not timing inferred from a COROS history payload.
    candidate = store.upsert_source(
        "coros", "synthetic-comparator", {}, sport="running", started_at_utc=START,
        distance_m=400, elapsed_seconds=120, ended_at_utc=END,
    )
    [assessment] = assess(store, source)["assessments"]
    result = show(store, assessment["id"])
    assert result["candidate_id"] == candidate
    assert result["provisional"]
    assert result["residuals"]["utc_start_s"] == 0
    assert result["residuals"]["utc_end_s"] == 0
    assert result["residuals"]["elapsed_s"] == 0
    assert result["residuals"]["timer_or_moving_s"] is None
    assert rows(store, "SELECT count(*) FROM normalized_evidence_versions") == [(0,)]


@pytest.mark.parametrize("elapsed", [False, -1, 1.5, "120", None, 2**63])
def test_malformed_elapsed_keeps_existing_discovery_rejection(local, elapsed):
    store, _, client = local
    result = run(client([{**summary(1), "elapsed_time": elapsed}]), store, max_requests=1)
    assert result["coverage"]["reason"] == "invalid_response"
    assert rows(store, "SELECT count(*) FROM component_acquisitions") == [(0,)]


@pytest.mark.parametrize(("start", "elapsed", "expected_elapsed"), [
    (START, 0, None),
    (START, None, None),
    (None, 120, 120),
    (START, 253_402_300_800, 253_402_300_800),  # End exceeds datetime's maximum year.
    (START, 2**63 - 1, float(2**63 - 1)),  # Duration itself overflows timedelta.
])
def test_unavailable_derived_end_is_not_projected(local, start, elapsed, expected_elapsed):
    store, _, client = local
    payload = {**summary(1), "start_date": start, "ended_at_utc": END}
    if elapsed is not None:
        payload["elapsed_time"] = elapsed
    assert run(client([payload]), store, max_requests=1)["coverage"]["state"] == "ended"
    [(evidence, provenance)] = rows(
        store, "SELECT evidence_json, provenance_json FROM component_acquisitions"
    )
    evidence = json.loads(evidence)
    if expected_elapsed is None:
        assert "elapsed_seconds" not in evidence
    else:
        assert evidence["elapsed_seconds"] == expected_elapsed
    assert "ended_at_utc" not in evidence
    assert "ended_at_utc" not in json.loads(provenance)


def test_coros_history_summary_remains_identity_only(local):
    store, _, _ = local
    payload = {"labelId": "synthetic-coros", "sportType": 200}
    persist_history(store, {"limit": 2}, [payload],
                    {"path": "synthetic.json", "sha256": "0" * 64}, START)
    [(source, version, raw, evidence)] = rows(store, """
        SELECT source_record_id, normalizer_version, raw_json, evidence_json
        FROM component_acquisitions WHERE status='success' AND component='summary'
    """)
    assert version == "projected-summary-v1"
    assert json.loads(raw) == payload and json.loads(evidence) == {"sport": "200"}
    with store.connection() as db:
        selected = _input(db, source, "coros")
    assert selected.data["sport"] == "unknown"
    assert all(selected.data[key] is None for key in ("start", "end", "elapsed_s"))
    assert rows(store, "SELECT outcome FROM coros_identity_observations") == [("accepted",)]
