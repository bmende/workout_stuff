"""Observed FIT intervals, including timer boundaries decoded from synthetic bytes."""

import struct
from datetime import UTC, datetime, timedelta, timezone

import pytest
from test_storage_safety import _fit_crc

from coaching.fit import review_fit, review_records

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _at(seconds):
    return _START + timedelta(seconds=seconds)


def _record(seconds, **fields):
    return {"timestamp": _at(seconds), **fields}


def _timer(seconds, action, **fields):
    return {"timestamp": _at(seconds), "event": "timer", "event_type": action, **fields}


def test_weighted_means_use_only_valid_left_values_with_explicit_units():
    records = [
        _record(0, heart_rate=100, speed=3, enhanced_speed=4, cadence=80, power=0),
        _record(2, heart_rate=140, speed=2, enhanced_speed=float("nan"), cadence=0, power=200),
        _record(7, heart_rate=255, speed=True, cadence=255, power=65535, estimated_power=250),
        _record(9, heart_rate=220, speed=6, cadence=100, power=350),  # No right neighbor.
    ]
    report = review_records(records, [], "synthetic")
    assert report == review_records(records, [], "synthetic", events=[])
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 9
    assert summary["paused_seconds_within_short_intervals"] is None
    assert report.provenance["timer_state"] == "unknown_no_timer_events_assumed_active"
    assert report.provenance["power_source"] == "fit_record_power_measurement_method_unknown"
    for field, unit, seconds, numerator in (
        ("heart_rate", "bpm", 7, 900),
        ("speed", "m/s", 7, 18),
        ("cadence", "rpm", 7, 160),
        ("power", "W", 7, 1000),
    ):
        assert summary["fields"][field] == {
            "unit": unit,
            "valid_seconds": seconds,
            "weighted_mean": pytest.approx(numerator / seconds),
        }
    assert report.coverage["fields"]["timestamp"] == {"valid": 4, "invalid": 0, "missing": 0}
    assert report.coverage["fields"]["enhanced_speed"] == {"valid": 1, "invalid": 1, "missing": 2}
    assert report.coverage["fields"]["speed"]["invalid"] == 1


def test_no_gap_bridging_or_sorting_and_no_estimated_power_fallback():
    records = [
        {"heart_rate": 250},
        _record(0, heart_rate=250),
        {"timestamp": _START.replace(tzinfo=None)},
        _record(4, heart_rate=120, estimated_power=200),
        _record(14, heart_rate=250),  # Exactly 10 seconds is eligible from the prior sample.
        _record(25, heart_rate=250),  # 11-second gap.
        _record(25, heart_rate=250),  # Duplicate.
        _record(24, heart_rate=250),  # Backwards clock.
        {"timestamp": float("inf")},
    ]
    report = review_records(records, [], "synthetic")
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 10
    assert summary["excluded_gap_seconds"] == 11
    assert summary["excluded_clock_reversal_seconds"] == 1
    assert summary["excluded_bounded_missing_timestamp_seconds"] == 4
    assert summary["fields"]["heart_rate"]["weighted_mean"] == 120
    assert summary["fields"]["power"] == {"unit": "W", "valid_seconds": 0, "weighted_mean": None}
    assert report.metrics["timestamp_gap_count"] == 3
    assert report.coverage["intervals"] == {
        "gap_count": 1,
        "nonmonotonic_count": 2,
        "clock_recovery_pair_count": 0,
        "missing_timestamp_pair_count": 4,
        "missing_timestamp_spans_without_duration": 2,
    }
    assert report.coverage["fields"]["timestamp"] == {"valid": 6, "invalid": 2, "missing": 1}


def test_timer_splits_intervals_same_time_uses_message_order_and_right_edge_is_exclusive():
    records = [_record(0, heart_rate=120), _record(5, heart_rate=150), _record(10, heart_rate=250)]
    records[1]["timestamp"] = _at(5).astimezone(timezone(timedelta(hours=-5)))
    events = [
        _timer(0, "start"),
        _timer(2, "stop"),
        _timer(4, "stop_all"),
        _timer(4, "start"),
        _timer(5, "stop"),
        _timer(6, "start"),
        _timer(10, "stop_all"),
    ]
    summary = review_records(records, [], "synthetic", events).metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 7
    assert summary["paused_seconds_within_short_intervals"] == 3
    assert summary["fields"]["heart_rate"]["weighted_mean"] == pytest.approx(
        (3 * 120 + 4 * 150) / 7
    )
    events[2:4] = reversed(events[2:4])
    reversed_report = review_records(records, [], "synthetic", events)
    assert reversed_report.metrics["observed_intervals"]["observed_eligible_seconds"] == 6


def test_timer_does_not_make_a_long_gap_eligible_or_observed_paused_time():
    records = [_record(0), _record(20), _record(22, power=200), _record(24)]
    events = [_timer(0, "start"), _timer(1, "stop_all"), _timer(21, "start")]
    summary = review_records(records, [], "synthetic", events).metrics["observed_intervals"]
    assert summary["excluded_gap_seconds"] == 20
    assert summary["observed_eligible_seconds"] == 3
    assert summary["paused_seconds_within_short_intervals"] == 1
    assert summary["fields"]["power"]["valid_seconds"] == 2


@pytest.mark.parametrize(
    "after_reversal,excluded_seconds,excluded_pairs", [([10], 6, 1), ([6, None, 7, 10], 5, 2)]
)
def test_clock_reversal_drops_overlapping_pairs_and_resumes_in_new_time(
    after_reversal, excluded_seconds, excluded_pairs
):
    records = [_record(0, heart_rate=100), _record(8), _record(4, heart_rate=240)]
    records += [
        {"heart_rate": 240} if t is None else _record(t, heart_rate=240)
        for t in after_reversal[:-1]
    ]
    records += [_record(after_reversal[-1], heart_rate=150), _record(13)]
    events = [_timer(0, "start"), _timer(7, "stop"), _timer(8, "start")]
    report = review_records(records, [], "synthetic", events)
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 10  # [0, 7) + [10, 13).
    assert summary["paused_seconds_within_short_intervals"] == 1  # [7, 8), counted once.
    assert summary["excluded_clock_reversal_seconds"] == 4
    assert summary["excluded_clock_recovery_pair_seconds"] == excluded_seconds
    assert report.coverage["intervals"]["clock_recovery_pair_count"] == excluded_pairs
    assert summary["fields"]["heart_rate"]["weighted_mean"] == 115


@pytest.mark.parametrize("action", [8, 9, "stop_disable", "stop_disable_all"])
def test_stop_disable_events_pause_until_next_start(action):
    records = [_record(0), _record(10)]
    events = [_timer(0, "start"), _timer(2, action), _timer(6, "start")]
    report = review_records(records, [], "synthetic", events)
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 6
    assert summary["paused_seconds_within_short_intervals"] == 4
    assert report.limitations == ()


def test_timer_unknown_before_boundary_and_after_ambiguous_event():
    records = [_record(0, heart_rate=120), _record(10)]
    events = [_timer(2, "start"), _timer(4, "marker"), _timer(8, "stop_all")]
    report = review_records(records, [], "synthetic", events=events)
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 2
    assert summary["paused_seconds_within_short_intervals"] == 2
    assert summary["excluded_unknown_timer_seconds"] == 6
    assert "ambiguous_fit_timer_event" in report.limitations
    events += [{"event": "timer", "event_type": "stop"}]
    report = review_records(records, [], "synthetic", events=events)
    assert report.metrics["observed_intervals"]["observed_eligible_seconds"] == 0
    assert report.metrics["observed_intervals"]["excluded_unknown_timer_seconds"] == 10
    assert "unplaced_fit_timer_event" in report.limitations


def test_review_fit_decodes_timer_messages_and_native_enhanced_speed(tmp_path):
    # Definition field triples: FIT field number, byte width, base type.
    def definition(local, global_number, fields):
        return (
            bytes((0x40 | local, 0, 0))
            + struct.pack("<HB", global_number, len(fields))
            + b"".join(bytes(field) for field in fields)
        )

    origin = 1104624000  # 2025-01-01 UTC from FIT epoch.

    def record(seconds, enhanced_mm_s, speed_mm_s, hr):
        return struct.pack("<BIIHB", 0, origin + seconds, enhanced_mm_s, speed_mm_s, hr)

    def event(seconds, action):
        return struct.pack("<BIBB", 1, origin + seconds, 0, action)

    data = definition(0, 20, [(253, 4, 0x86), (73, 4, 0x86), (6, 2, 0x84), (3, 1, 0x02)])
    data += definition(1, 21, [(253, 4, 0x86), (0, 1, 0x00), (1, 1, 0x00)])
    data += event(0, 0) + record(0, 4000, 3000, 120)  # Timer start.
    data += event(2, 1) + record(5, 0xFFFFFFFF, 2000, 160)  # Timer stop, enhanced invalid.
    data += event(7, 0) + record(10, 6000, 3000, 180) + event(10, 4)  # Start, stop_all.
    header = struct.pack("<BBHI4s", 14, 0x10, 0x0100, len(data), b".FIT")
    header += struct.pack("<H", _fit_crc(header))
    body = header + data
    fixture = tmp_path / "synthetic-timer.fit"
    fixture.write_bytes(body + struct.pack("<H", _fit_crc(body)))

    report = review_fit(fixture, "synthetic")
    assert report == review_fit(fixture, "synthetic")
    assert report.provenance["timer_state"] == "fit_timer_events"
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 5
    assert summary["paused_seconds_within_short_intervals"] == 5
    assert summary["fields"]["heart_rate"]["weighted_mean"] == 144
    assert summary["fields"]["speed"]["weighted_mean"] == pytest.approx(2.8)


def test_review_fit_uses_compressed_speed_only_when_native_speed_is_invalid(tmp_path):
    # The packed field is three bytes: low 12 bits speed in hundredths of m/s,
    # high 12 bits compressed distance. Place it after native fields deliberately.
    fields = bytes((253, 4, 0x86, 73, 4, 0x86, 6, 2, 0x84, 8, 3, 0x0D))
    data = bytes((0x40, 0, 0)) + struct.pack("<HB", 20, 4) + fields
    for seconds, enhanced, native, packed in (
        (0, 0xFFFFFFFF, 0xFFFF, 250),  # Valid compressed fallback: 2.5 m/s.
        (2, 0xFFFFFFFF, 3000, 450),  # Native legacy: 3 m/s, not packed 4.5.
        (5, 6000, 3000, 450),  # Native enhanced: 6 m/s.
        (6, 0xFFFFFFFF, 0xFFFF, 0xFFF),  # No valid speed.
        (8, 0xFFFFFFFF, 0xFFFF, 0),
    ):
        data += struct.pack("<BIIH", 0, 1104624000 + seconds, enhanced, native)
        data += (0x123000 | packed).to_bytes(3, "little")
    header = struct.pack("<BBHI4s", 14, 0x10, 0x0100, len(data), b".FIT")
    header += struct.pack("<H", _fit_crc(header))
    body = header + data
    fixture = tmp_path / "synthetic-compressed-speed.fit"
    fixture.write_bytes(body + struct.pack("<H", _fit_crc(body)))

    report = review_fit(fixture, "synthetic")
    summary = report.metrics["observed_intervals"]
    assert summary["observed_eligible_seconds"] == 8
    assert summary["fields"]["speed"] == {
        "unit": "m/s",
        "valid_seconds": 6,
        "weighted_mean": pytest.approx((2 * 2.5 + 3 * 3 + 6) / 6),
    }
    assert report.coverage["fields"]["enhanced_speed"] == {"valid": 1, "invalid": 4, "missing": 0}
