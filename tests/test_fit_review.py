import gzip
from datetime import UTC, datetime, timedelta

import pytest

from coaching.fit import FitImportError, import_fit, review_records


def test_fit_full_record_coverage_invalid_hr_and_gaps():
    start = datetime(2025, 1, 1, tzinfo=UTC)
    review = review_records(
        [
            {"timestamp": start, "heart_rate": 120, "distance": 0.0, "speed": 3.0},
            {"timestamp": start + timedelta(seconds=1), "heart_rate": 255, "distance": 3.0},
            {"timestamp": start + timedelta(seconds=20), "heart_rate": None, "distance": 6.0},
        ],
        [{"total_distance": 6.0}],
        "fixture",
    )
    assert review.metrics["record_count"] == 3
    assert review.metrics["lap_count"] == 1
    assert review.coverage["fields"]["heart_rate"] == {"valid": 1, "missing": 0, "invalid": 2}
    assert review.coverage["fields"]["speed"]["missing"] == 2
    assert review.metrics["timestamp_gap_count"] == 1
    assert review.limitations == ("timestamp_gaps_or_nonmonotonic",)


def test_gz_import_cleans_decoded_temporary_file_on_invalid_fit(tmp_path):
    source = tmp_path / "activity.fit.gz"
    with gzip.open(source, "wb") as archive:
        archive.write(b"not a FIT file")
    raw_dir = tmp_path / "raw"

    with pytest.raises(FitImportError, match="readable FIT"):
        import_fit(source, raw_dir)

    assert not (raw_dir / "activity.fit.decoded.tmp").exists()
