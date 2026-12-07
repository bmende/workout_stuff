"""Synthetic FIT protocol bytes with independently specified SI expectations."""

import gzip
import struct
from datetime import UTC, datetime

import pytest
from test_storage_safety import _fit_crc

from coaching.fit import import_fit, review_fit


def workout_fit():
    # FIT little-endian definition: record global message20; timestamp(uint32),
    # HR(uint8), distance(uint32,scale100), speed(uint16,scale1000).
    full = (
        bytes([0x40, 0, 0])
        + struct.pack("<HB", 20, 4)
        + bytes(
            [
                253,
                4,
                0x86,
                3,
                1,
                0x02,
                5,
                4,
                0x86,
                6,
                2,
                0x84,
            ]
        )
    )
    # Local1 deliberately omits HR and speed: the decoder must retain the record.
    sparse = (
        bytes([0x41, 0, 0])
        + struct.pack("<HB", 20, 2)
        + bytes(
            [
                253,
                4,
                0x86,
                5,
                4,
                0x86,
            ]
        )
    )
    # Lap global19, start_time, total_elapsed_time(scale1000),distance(scale100).
    lap = (
        bytes([0x42, 0, 0])
        + struct.pack("<HB", 19, 3)
        + bytes(
            [
                2,
                4,
                0x86,
                7,
                4,
                0x86,
                9,
                4,
                0x86,
            ]
        )
    )
    # 2025-01-01 UTC, measured from the FIT epoch 1989-12-31 UTC.
    start = 1104624000
    data = full
    data += bytes([0]) + struct.pack("<IBIH", start, 120, 0, 3000)
    data += bytes([0]) + struct.pack("<IBIH", start + 1, 255, 300, 3000)
    data += sparse + bytes([1]) + struct.pack("<II", start + 20, 600)
    data += lap + bytes([2]) + struct.pack("<III", start, 20000, 600)
    header = struct.pack("<BBHI4s", 14, 0x10, 0x0100, len(data), b".FIT")
    header += struct.pack("<H", _fit_crc(header))
    body = header + data
    return body + struct.pack("<H", _fit_crc(body))


@pytest.mark.parametrize("compressed", [False, True])
def test_real_fit_decoder_records_sentinel_gaps_laps(tmp_path, compressed):
    payload = workout_fit()
    source = tmp_path / ("synthetic.fit.gz" if compressed else "synthetic.fit")
    source.write_bytes(gzip.compress(payload, mtime=0) if compressed else payload)
    digest, stored = import_fit(source, tmp_path / "raw")
    assert stored.read_bytes() == source.read_bytes()
    report = review_fit(stored, digest)
    assert report == review_fit(stored, digest)
    assert report.metrics["record_count"] == 3
    assert report.metrics["lap_count"] == 1
    assert report.metrics["timestamp_gap_count"] == 1
    assert report.limitations == ("timestamp_gaps_or_nonmonotonic",)
    assert report.coverage["fields"]["heart_rate"] == {"valid": 1, "invalid": 1, "missing": 1}
    assert report.coverage["fields"]["speed"] == {"valid": 2, "invalid": 0, "missing": 1}
    assert report.coverage["fields"]["distance"] == {"valid": 3, "invalid": 0, "missing": 0}
    assert report.coverage["timestamp_count"] == 3
    assert report.metrics["laps"] == [
        {
            "start_time": datetime(2025, 1, 1, tzinfo=UTC),
            "total_elapsed_time": 20.0,
            "total_distance": 6.0,
        }
    ]
    assert report.provenance["original_fit"] == "available"
    assert report.provenance["parser"].startswith("fitdecode ")
