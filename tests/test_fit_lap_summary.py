"""Per-lap FIT analytics from synthetic records and real decoder output."""

import struct
from copy import deepcopy
from datetime import UTC, datetime, timedelta

import pytest
from test_fit_decoder_coverage import workout_fit
from test_storage_safety import _fit_crc

from coaching.fit import review_fit, review_records

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _at(seconds):
    return _START + timedelta(seconds=seconds)


def _record(seconds, **fields):
    return {"timestamp": _at(seconds), **fields}


def _lap(start, end, **fields):
    return {"start_time": _at(start), "timestamp": _at(end), **fields}


def _timer(seconds, action):
    return _record(seconds, event="timer", event_type=action)


def test_adjacent_laps_clip_original_left_samples_and_timer_portions():
    records = [
        _record(0, heart_rate=100, speed=3, enhanced_speed=4, cadence=80, power=0),
        _record(6, heart_rate=140, speed=2, cadence=255, power=200),
        _record(10, heart_rate=250, speed=6, cadence=100, power=350),
    ]
    laps = [
        _lap(0, 4, total_distance=12.5, total_elapsed_time=4, total_timer_time=3, unknown_99=7),
        _lap(4, 10),
    ]
    original = deepcopy(laps)
    events = [_timer(0, "start"), _timer(3, "stop"), _timer(5, "start")]
    report = review_records(records, laps, "synthetic", events)
    assert report == review_records(records, deepcopy(laps), "synthetic", events)
    assert report.metrics["laps"] == laps == original
    first, second = report.metrics["lap_summaries"]
    assert [first["ordinal"], second["ordinal"]] == [1, 2]
    assert first["end_source"] == "timestamp"
    assert first["end_time"] == second["start_time"] == _at(4)
    assert first["source_metrics"] == {
        "total_distance": {"value": 12.5, "unit": "m"},
        "total_elapsed_time": {"value": 4, "unit": "s"},
        "total_timer_time": {"value": 3, "unit": "s"},
    }
    assert first["pace"] is None
    assert first["pace_unavailable_reason"] == "not_computed"
    assert first["unavailable_reason"] is second["unavailable_reason"] is None

    a, b = first["observed_intervals"], second["observed_intervals"]
    assert (a["observed_eligible_seconds"], b["observed_eligible_seconds"]) == (3, 5)
    assert a["paused_seconds_within_short_intervals"] == 1
    assert b["paused_seconds_within_short_intervals"] == 1
    assert (
        a["observed_eligible_seconds"] + b["observed_eligible_seconds"]
        == report.metrics["observed_intervals"]["observed_eligible_seconds"]
    )
    for field, unit, first_mean, second_seconds, second_mean in (
        ("heart_rate", "bpm", 100, 5, 132),
        ("speed", "m/s", 4, 5, 2.4),
        ("cadence", "rpm", 80, 1, 80),
        ("power", "W", 0, 5, 160),
    ):
        assert a["fields"][field] == {"unit": unit, "valid_seconds": 3, "weighted_mean": first_mean}
        assert b["fields"][field] == {
            "unit": unit,
            "valid_seconds": second_seconds,
            "weighted_mean": second_mean,
        }


def test_clipping_does_not_rescue_gap_clock_recovery_or_missing_record_pairs():
    records = [
        _record(0, heart_rate=100),
        _record(8, heart_rate=250),
        _record(4, heart_rate=240),
        _record(10, heart_rate=150),  # The pair 4–10 is dropped in full.
        _record(12, heart_rate=250),
        _record(24, heart_rate=250),  # The pair 12–24 is an over-limit gap.
        {"heart_rate": 250},
        _record(27, heart_rate=170),
        _record(31),
    ]
    # Laps in a different order from their time windows still retain their FIT ordinals.
    laps = [_lap(26, 29), _lap(8, 10), _lap(2, 6), _lap(11, 14), _lap(14, 26)]
    report = review_records(records, laps, "synthetic")
    summaries = report.metrics["lap_summaries"]
    assert [lap["ordinal"] for lap in summaries] == [1, 2, 3, 4, 5]
    assert [lap["observed_intervals"]["fields"]["heart_rate"] for lap in summaries] == [
        {"unit": "bpm", "valid_seconds": seconds, "weighted_mean": mean}
        for seconds, mean in [(2, 170), (0, None), (4, 100), (1, 150), (0, None)]
    ]
    for index in (1, 4):
        lap = summaries[index]
        assert lap["unavailable_reason"] == "no_eligible_record_intervals_in_lap"
        assert lap["observed_intervals"]["paused_seconds_within_short_intervals"] is None


@pytest.mark.parametrize(
    ("lap", "reason"),
    [
        ({"timestamp": _at(5)}, "missing_or_invalid_lap_start_time"),
        ({"start_time": _START.replace(tzinfo=None)}, "missing_or_invalid_lap_start_time"),
        (_lap(5, 5, total_elapsed_time=2), "lap_end_not_after_start"),
        (_lap(5, 4), "lap_end_not_after_start"),
        (
            {"start_time": _at(0), "timestamp": None, "total_elapsed_time": 5},
            "invalid_lap_end_timestamp",
        ),
        (
            {"start_time": _at(0), "total_timer_time": 5},
            "missing_end_and_no_valid_lap_elapsed_time",
        ),
        *[
            (
                {"start_time": _at(0), "total_elapsed_time": elapsed},
                "missing_end_and_no_valid_lap_elapsed_time",
            )
            for elapsed in (0, -1, True, float("inf"), 0xFFFFFFFF / 1000)
        ],
    ],
)
def test_invalid_boundaries_do_not_guess_a_window(lap, reason):
    report = review_records([_record(0, heart_rate=100), _record(10)], [lap], "synthetic")
    (summary,) = report.metrics["lap_summaries"]
    assert summary["unavailable_reason"] == reason
    assert summary["observed_intervals"] is None


def test_overlapping_windows_are_all_rejected_but_adjacency_is_allowed():
    laps = [_lap(2, 3), _lap(0, 5), _lap(5, 9), _lap(4, 5)]
    report = review_records([_record(0, heart_rate=100), _record(9)], laps, "synthetic")
    first, enclosing, adjacent, tail = report.metrics["lap_summaries"]
    for summary in (first, enclosing, tail):
        assert summary["unavailable_reason"] == "overlapping_lap_windows"
        assert summary["observed_intervals"] is None
    assert adjacent["ordinal"] == 3
    assert adjacent["unavailable_reason"] is None
    assert adjacent["observed_intervals"]["observed_eligible_seconds"] == 4


def test_unknown_and_paused_timer_time_does_not_produce_means():
    records = [_record(0, heart_rate=100), _record(8, heart_rate=150), _record(10)]
    events = [_timer(2, "stop"), _timer(8, "start")]
    report = review_records(records, [_lap(1, 7), _lap(8, 10)], "synthetic", events)
    inactive, active = report.metrics["lap_summaries"]
    assert inactive["unavailable_reason"] == "no_active_time_in_eligible_record_intervals"
    summary = inactive["observed_intervals"]
    assert summary["excluded_unknown_timer_seconds"] == 1
    assert summary["paused_seconds_within_short_intervals"] == 5
    assert summary["fields"]["heart_rate"]["weighted_mean"] is None
    assert active["observed_intervals"]["fields"]["heart_rate"]["weighted_mean"] == 150


def test_real_decoder_elapsed_fallback_preserves_raw_lap(tmp_path):
    source = tmp_path / "synthetic.fit"
    source.write_bytes(workout_fit())
    report = review_fit(source, "synthetic")
    assert report == review_fit(source, "synthetic")
    assert report.metrics["laps"] == [
        {"start_time": _START, "total_elapsed_time": 20.0, "total_distance": 6.0}
    ]
    (lap,) = report.metrics["lap_summaries"]
    assert lap["end_time"] == _at(20)
    assert lap["end_source"] == "start_time_plus_total_elapsed_time"
    assert lap["source_metrics"]["total_timer_time"] == {"value": None, "unit": "s"}
    assert lap["observed_intervals"]["fields"]["heart_rate"] == {
        "unit": "bpm",
        "valid_seconds": 1,
        "weighted_mean": 120,
    }


def test_real_decoder_lap_summaries_ignore_developer_name_collisions(tmp_path):
    def definition(local, global_number, fields, developer_fields=b""):
        return (
            bytes((0x40 | (0x20 if developer_fields else 0) | local, 0, 0))
            + struct.pack("<HB", global_number, len(fields) // 3)
            + bytes(fields)
            + developer_fields
        )

    data = definition(0, 207, (3, 1, 0x02)) + b"\x00\x00"  # Developer index zero.
    data += definition(1, 206, (0, 1, 0x02, 1, 1, 0x02, 2, 1, 0x02, 3, 20, 7, 8, 4, 7))
    developer_fields = bytearray()
    for number, (name, unit) in enumerate(
        [
            (b"total_distance", b"km"),
            (b"total_elapsed_time", b"min"),
            (b"start_time", b"s"),
            (b"timestamp", b"s"),
        ]
    ):
        data += struct.pack("<BBBB20s4s", 1, 0, number, 0x86, name, unit)
        developer_fields.extend((number, 4, 0))

    start = 1104624000  # 2025-01-01 UTC in the FIT epoch.
    data += definition(3, 20, (253, 4, 0x86, 3, 1, 0x02))
    data += struct.pack("<BIBBIB", 3, start, 120, 3, start + 5, 140)
    data += definition(2, 19, (2, 4, 0x86, 7, 4, 0x86, 9, 4, 0x86), b"\x04" + developer_fields)
    # Native: 5 s, 3000 m, no end timestamp. Developer values come last.
    data += struct.pack("<B7I", 2, start, 5000, 300000, 3, 1, start + 1, start + 2)
    header = struct.pack("<BBHI4s", 14, 0x20, 0x0100, len(data), b".FIT")
    body = header + struct.pack("<H", _fit_crc(header)) + data
    source = tmp_path / "developer-lap.fit"
    source.write_bytes(body + struct.pack("<H", _fit_crc(body)))

    report = review_fit(source, "synthetic")
    assert report.metrics["laps"] == [
        {
            "start_time": start + 1,
            "total_elapsed_time": 1,
            "total_distance": 3,
            "timestamp": start + 2,
        }
    ]
    (lap,) = report.metrics["lap_summaries"]
    assert lap["start_time"] == _START
    assert lap["end_time"] == _at(5)
    assert lap["end_source"] == "start_time_plus_total_elapsed_time"
    assert lap["source_metrics"]["total_distance"] == {"value": 3000, "unit": "m"}
    assert lap["source_metrics"]["total_elapsed_time"] == {"value": 5, "unit": "s"}
    assert lap["observed_intervals"]["fields"]["heart_rate"] == {
        "unit": "bpm",
        "valid_seconds": 5,
        "weighted_mean": 120,
    }
