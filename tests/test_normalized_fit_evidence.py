import io

import fitdecode
import pytest
from _evidence_support import START, normalize, payloads, workout_fit

from coaching import evidence_service, normalized_evidence
from coaching.evidence_service import EvidenceError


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


def test_fit_timer_conflict_keeps_observed_coverage_only():
    report = evidence_service._decode_fit(workout_fit(timer_scenario=(30, 2000, [(0, 0)])))
    assert report["matching"]["timer_or_moving_s"] == 2
    assert report["source_state_intervals"] == [[0, 30, "active"]]
    assert report["matching"]["state_intervals"] == [[0, 30, "unknown"]]
    assert report["coverage"]["hr"]["observed_seconds"] == 30
    assert report["coverage"]["hr"]["active_seconds"] == 0
    assert "fit_timer_duration_conflict" in report["limitations"]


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
