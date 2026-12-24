import struct
from hashlib import sha256

import pytest
from test_storage_safety import _fit_crc

from coaching.fit_decode import strict_parser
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


@pytest.fixture
def retained_fit(store, request):
    parser = getattr(request, 'param', strict_parser())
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
                      (1, ?, ?, ?, '2', ?, ?, 'downloadActivityFitFiles', 'blob', ?, ?)""",
                   (source_id, digest, label, START, parser, digest, "not-a-build-input"))
        db.execute("INSERT INTO live_fit_source_file_relations VALUES (?, ?, 1)",
                   (source_id, digest))
    return source_id, label, target, data
