import pytest
from _evidence_support import normalize, payloads, stream


@pytest.mark.parametrize('aux_basis', ['distance', 'time'])
def test_strava_distance_basis_time_is_seconds_without_aux_alignment(aux_basis):
    summary, detail, streams = payloads()
    streams['time'].update(series_type='distance', units='s')
    for key in ('distance', 'heartrate', 'moving'):
        streams[key]['series_type'] = aux_basis
    report = normalize(summary, detail, streams)
    assert report['matching']['time_s'] == [4, 5, 6, 7, 8, 24, 25]
    assert report['matching']['distance_series_m'] is None
    assert report['matching']['hr_series_bpm'] is None
    assert report['matching']['state_intervals'] == [[0, 30, 'unknown']]
    assert report['gaps']['time'] == [[0, 4, 'unobserved'], [8, 24, 'unobserved'],
                                     [25, 30, 'unobserved']]
    assert {f'{key}_alignment_unverified' for key in ('distance', 'heartrate', 'moving')} <= set(
        report['limitations'])
    assert streams['time']['series_type'] == 'distance'


@pytest.mark.parametrize('metadata', [
    {'series_type': None}, {'series_type': 'unknown'}, {'units': 'm'},
    {'data': [4, True]}, {'data': [-1, 5]}, {'data': [4, 4]}, {'data': [5, 4]},
    {'data': [4, 31]}, {'data': [4, 2**63]}, {'data': [4, 5.5]},
])
def test_strava_distance_basis_invalid_time(metadata):
    summary, detail, streams = payloads()
    streams['time']['series_type'] = 'distance'
    streams['time'].update(metadata)
    assert normalize(summary, detail, streams)['matching']['time_s'] == []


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
