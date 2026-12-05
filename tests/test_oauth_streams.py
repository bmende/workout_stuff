from datetime import UTC, datetime

import pytest

from coaching.oauth import OAuthError, OAuthStateStore
from coaching.streams import review_strava_streams


def test_oauth_callback_security():
    states = OAuthStateStore()
    now = datetime.now(UTC)
    state = states.issue(["read"], now=now)
    assert (
        states.validate_callback(
            f"http://127.0.0.1/?code=safe&state={state.value}&scope=read", {"read"}, now=now
        )["code"]
        == "safe"
    )
    with pytest.raises(OAuthError):
        states.validate_callback(
            f"http://127.0.0.1/?code=x&state={state.value}&scope=read", {"read"}, now=now
        )
    with pytest.raises(OAuthError):
        states.validate_callback("http://127.0.0.1/?error=access_denied", {"read"}, now=now)


def test_strava_stream_review_coverage():
    review = review_strava_streams(
        [
            {"type": "time", "series_type": "time", "data": [0, 1, 1]},
            {"type": "heartrate", "series_type": "time", "data": [100, None]},
        ],
        "1",
    )
    assert review.metrics["elapsed_s"] is None
    assert review.coverage["fields"]["heartrate"]["invalid"] == 1
    assert "non_monotonic_or_invalid_time" in review.limitations
    assert review.provenance["original_fit"] == "unavailable"
