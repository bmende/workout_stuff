from math import inf, nextafter

import pytest

from coaching.match_rules import RULES_VERSION, compare, trace_corroboration


def _input(*, hr=None, speeds=None, bins=12, elapsed=120):
    times = list(range(0, (bins + 1) * 10, 10))
    distance = None
    if speeds is not None:
        distance = [0]
        for speed in speeds:
            distance.append(distance[-1] + speed * 10)
    return dict(start=0, end=elapsed, elapsed_s=elapsed, trusted_bounds=True,
                timer_or_moving_s=None, state_kind=None, distance_m=None,
                sport='running', subtype='generic', time_s=times,
                state_intervals=[[0, elapsed, 'active']], hr_series_bpm=hr,
                distance_series_m=distance)


@pytest.mark.parametrize(('bins', 'elapsed', 'expected'), [
    (6, 75, True), (5, 60, False), (6, nextafter(75, inf), False),
])
def test_trace_duration_and_coverage_use_inclusive_unrounded_limits(bins, elapsed, expected):
    activity = _input(hr=[110] * bins + [120], bins=bins, elapsed=elapsed)
    result = trace_corroboration(activity, activity)
    assert result['corroborated'] is expected
    assert result['signals']['heart_rate']['compared_seconds'] == bins * 10


@pytest.mark.parametrize(('offsets', 'expected'), [
    ([3] * 13, True), ([3.00001] * 13, False),
    ([3] * 8 + [5] * 5, True), ([3] * 8 + [5.00001] * 5, False),
])
def test_hr_residual_limits_use_raw_values(offsets, expected):
    hr = [110] * 7 + [120] * 6
    a = _input(hr=hr)
    b = _input(hr=[value + offset for value, offset in zip(hr, offsets, strict=True)])
    assert trace_corroboration(a, b)['corroborated'] is expected


@pytest.mark.parametrize(('low', 'high', 'expected'), [(110, 120, True), (110, 119.9999, False)])
def test_hr_variation_must_reach_minimum_on_both_sides(low, high, expected):
    a = _input(hr=[110] * 7 + [120] * 6)
    b = _input(hr=[low] * 7 + [high] * 6)
    assert trace_corroboration(a, b)['corroborated'] is expected


@pytest.mark.parametrize(('offsets', 'expected'), [
    ([0.25] * 12, True), ([0.25001] * 12, False),
    ([0.25] * 8 + [0.5] * 4, True), ([0.25] * 8 + [0.50001] * 4, False),
])
def test_distance_residual_limits_use_raw_values(offsets, expected):
    speeds = [2] * 6 + [2.5] * 6
    a = _input(speeds=speeds)
    b = _input(speeds=[value + offset for value, offset in zip(speeds, offsets, strict=True)])
    assert trace_corroboration(a, b)['corroborated'] is expected


def test_trace_result_is_deterministic_and_invariant_to_input_order_and_distance_origin():
    a = _input(speeds=[2] * 6 + [2.5] * 6, hr=[110] * 7 + [120] * 6)
    b = dict(a, distance_series_m=[v + 500 for v in a['distance_series_m']])
    result = trace_corroboration(a, b)
    assert result == trace_corroboration(b, a)
    assert result['policy_version'] == 'verified-trace-v1'
    assert result['channels'] == ['distance_progression', 'heart_rate']
    assert result['signals']['distance_progression'] == dict(
        basis='verified_active_state', status='compared', sufficient=True,
        denominator_seconds=120, compared_seconds=120, coverage_fraction=1, progress_m=270,
        median_abs_residual=0, p75_abs_residual=0)


def test_distance_needs_at_least_100_m_on_each_side_not_variable_pace():
    a = _input(speeds=[2] * 5 + [0], bins=6, elapsed=60)
    b = dict(a, distance_series_m=[0, 20, 40, 60, 80, 99.9999, 99.9999])
    assert trace_corroboration(a, a)['channels'] == ['distance_progression']
    result = trace_corroboration(a, b)
    assert result['channels'] == []
    assert result['signals']['distance_progression']['progress_m'] == 99.9999


def test_unshared_windows_do_not_count_toward_hr_range_or_distance_progress():
    # The second side has no sample at 30s, leaving two unshared windows. The first
    # side's spike and extra distance in these windows cannot count as evidence.
    a = _input(hr=[120] * 3 + [150] + [120] * 9,
               speeds=[0.5] * 2 + [3, 3] + [0.5] * 8)
    b = dict(a)
    for key in ('hr_series_bpm', 'distance_series_m'):
        b[key] = [None if i == 3 else value for i, value in enumerate(a[key])]
    result = trace_corroboration(a, b)
    assert result['channels'] == []
    assert result['signals']['heart_rate']['range_bpm'] == 0
    assert result['signals']['distance_progression']['progress_m'] == 50
    assert result['signals']['heart_rate']['compared_seconds'] == 100


def test_validated_recorded_state_can_qualify_but_retains_its_basis():
    a = _input(hr=[120] * 12 + [130])
    b = dict(a, state_intervals=[[0, 120, 'unknown']],
             identity_state_intervals=a['state_intervals'])
    result = trace_corroboration(a, b)
    assert result['channels'] == ['heart_rate']
    assert result['signals']['heart_rate']['basis'] == 'unverified_recorded_state'


def test_missing_flat_and_unsupported_trace_leave_manual_high_unchanged():
    flat = _input(speeds=[0] * 12, hr=[120] * 13)
    missing = _input()
    varying = _input(hr=[110] * 7 + [130] * 6)
    no_active = dict(varying, state_intervals=[[0, 120, 'unknown']])
    for a, b in [(flat, flat), (missing, missing), (no_active, varying)]:
        assert trace_corroboration(a, b)['corroborated'] is False
        assert compare(a, b, (None, None))['confidence'] == 'high'
    assert RULES_VERSION == 'local-match-v3'


@pytest.mark.parametrize('nonfinite', [inf, float('nan')])
def test_nonfinite_values_cannot_corroborate(nonfinite):
    a = _input(hr=[120] * 6 + [130] * 7)
    b = dict(a, hr_series_bpm=[nonfinite] * 6 + [130] * 7)
    assert trace_corroboration(a, b)['channels'] == []
