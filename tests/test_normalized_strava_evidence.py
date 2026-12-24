from copy import deepcopy

import pytest
from _evidence_support import normalize, payloads, stream


@pytest.fixture(params=['time', 'distance'])
def matching_basis(request):
    summary, detail, streams = payloads()
    for candidate in streams.values():
        candidate['series_type'] = request.param
    return summary, detail, streams


@pytest.mark.parametrize('metadata', [
    {'series_type': None}, {'series_type': 'unknown'}, {'units': 'm'},
    # Keep lengths and sizes equal so only the bad offsets prevent pairing.
    *({'data': [*prefix, 6, 7, 8, 24, 25]} for prefix in (
        [4, True], [-1, 5], [4, 4], [5, 4], [4, 31], [4, 2**63], [4, 5.5],
    )),
])
def test_strava_invalid_time_excludes_all_auxiliaries(matching_basis, metadata):
    summary, detail, streams = matching_basis
    streams['time'].update(metadata)
    report = normalize(summary, detail, streams)
    assert report['matching']['time_s'] == []
    assert report['matching']['distance_series_m'] is None
    assert report['matching']['hr_series_bpm'] is None
    assert report['matching']['state_intervals'] == [[0, 30, 'unknown']]
    expected = 'invalid_time_offsets' if 'data' in metadata else 'invalid_time_stream_metadata'
    assert expected in report['limitations']
    assert {'unaligned_distance_stream', 'unaligned_heartrate_stream',
            'unaligned_moving_stream'} <= set(report['limitations'])


@pytest.mark.parametrize('resolution', [None, 'low', 'medium', 'high'])
def test_strava_offsets_pauses_and_gaps(matching_basis, resolution):
    _, _, streams = matching_basis
    for key, units in [('time', 's'), ('distance', 'm'), ('heartrate', 'bpm'), ('moving', 'bool')]:
        streams[key].update(type=key, units=units)
        if resolution is not None:
            streams[key]['resolution'] = resolution
    original = deepcopy(matching_basis)
    report = normalize(*matching_basis)
    assert matching_basis == original
    assert normalize(*matching_basis) == report
    assert report['matching']['distance_series_m'] == [2, 4, 5, 5, 6, 20, 25]
    assert report['matching']['hr_series_bpm'] == [110, 120, 130, None, 125, 120, 121]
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


@pytest.mark.parametrize('metadata', [
    {'type': 'distance'}, {'units': 'rpm'}, {'series_type': None},
    {'resolution': None}, {'original_size': True}, {'original_size': 6},
])
def test_equal_length_does_not_override_invalid_stream_metadata(matching_basis, metadata):
    _, _, streams = matching_basis
    streams['heartrate'].update(metadata)
    report = normalize(*matching_basis)
    assert report['matching']['hr_series_bpm'] is None
    assert 'invalid_heartrate_stream_metadata' in report['limitations']
    assert report['matching']['distance_series_m'] is not None
    assert report['matching']['state_intervals'][1] == [4, 5, 'active']


@pytest.mark.parametrize('key, result_key', [
    ('distance', 'distance_series_m'), ('heartrate', 'hr_series_bpm'),
    ('moving', 'state_intervals'),
])
def test_cross_basis_disagreement_rejects_only_that_auxiliary(matching_basis, key, result_key):
    _, _, streams = matching_basis
    good = normalize(*matching_basis)['matching']
    streams[key]['series_type'] = 'distance' if streams['time']['series_type'] == 'time' else 'time'
    report = normalize(*matching_basis)
    rejected = [[0, 30, 'unknown']] if key == 'moving' else None
    assert report['matching'] == {**good, result_key: rejected}
    assert f'unaligned_{key}_stream' in report['limitations']


@pytest.mark.parametrize('time_resolution, hr_resolution', [
    ('high', 'low'), ('high', None), (None, 'high'),
])
def test_resolutions_must_match(matching_basis, time_resolution, hr_resolution):
    _, _, streams = matching_basis
    for key, resolution in [('time', time_resolution), ('heartrate', hr_resolution)]:
        if resolution is not None:
            streams[key]['resolution'] = resolution
    report = normalize(*matching_basis)
    assert report['matching']['hr_series_bpm'] is None
    assert 'unaligned_heartrate_stream' in report['limitations']


def test_unequal_lengths_cannot_pair_even_when_each_is_full_length(matching_basis):
    _, _, streams = matching_basis
    streams['heartrate']['data'].pop()
    streams['heartrate']['original_size'] -= 1
    report = normalize(*matching_basis)
    assert report['matching']['hr_series_bpm'] is None
    assert 'unaligned_heartrate_stream' in report['limitations']


def test_invalid_auxiliary_values_remain_missing(matching_basis):
    summary, detail, streams = matching_basis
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


@pytest.mark.parametrize('affected', ['time', 'heartrate', 'both'])
@pytest.mark.parametrize('size', [None, 100], ids=['missing', 'larger-than-returned'])
def test_alignment_requires_full_returned_size_on_both_streams(matching_basis, affected, size):
    _, _, streams = matching_basis
    for key in ('time', 'heartrate'):
        if affected in (key, 'both'):
            if size is None:
                del streams[key]['original_size']
            else:
                streams[key]['original_size'] = size
    report = normalize(*matching_basis)
    assert report["matching"]["time_s"][0] == 4
    assert report["matching"]["hr_series_bpm"] is None
    assert "unaligned_heartrate_stream" in report["limitations"]
