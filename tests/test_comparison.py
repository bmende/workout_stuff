from coaching.comparison import comparison_report
from coaching.streams import review_strava_streams


def test_stream_fit_comparison_provenance_and_unavailable_fields():
    stream = review_strava_streams([{"type": "time", "data": [0, 1]}], "run-1")
    report = comparison_report(
        strava_id="run-1", coros_label_id="coros-run", stream=stream, fit=None
    )
    assert report["comparison_status"] == "incomplete_no_fit"
    assert report["raw_samples_excluded"]
