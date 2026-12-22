import json
from contextlib import nullcontext

import httpx
import pytest
from _strava_queue_support import _anchored, _samples, rows, run, summary
from _strava_queue_support import local as local

from coaching.strava_commands import (
    StravaCommandError,
    refresh_strava_components,
    reset_strava_components,
    sync_strava,
)
from coaching.strava_snapshots import current_strava_snapshot


def _refresh(store, client, kind, **kwargs):
    return refresh_strava_components(
        client, store, source_ids=[1], components=[kind], lock=nullcontext, **kwargs,
    )


@pytest.mark.parametrize("response,state", [(httpx.Response(400), "blocked"), ({}, "unavailable")])
def test_refresh_preserves_last_good_versions_and_invalidates_changed_anchor(
    local, response, state,
):
    store, _, client = local
    metadata = _anchored()
    run(client([metadata], metadata, _samples()), store)
    original = current_strava_snapshot(store, 1)
    assert original
    refresh = client(response)
    result = _refresh(store, refresh, "streams")
    assert [call[1] for call in refresh.http.calls] == ["streams"]
    [job] = result["components"]
    assert (job["state"], job["last_good_fetch_id"]) == (state, original["streams_fetch_id"])
    assert current_strava_snapshot(store, 1) == original
    assert "synthetic-private-title" not in json.dumps(result)
    changed = {**metadata, "elapsed_time": 11}
    run(client([changed]), store)
    assert current_strava_snapshot(store, 1) is None
    _refresh(store, client(changed), "detail")
    assert current_strava_snapshot(store, 1) is None
    reset_strava_components(store, source_ids=[1], components=["streams"], lock=nullcontext)
    sync_strava(client(_samples()), store, drain_only=True, lock=nullcontext)
    current = current_strava_snapshot(store, 1)
    assert current and current["input_fingerprint"] != original["input_fingerprint"]
    assert rows(store, "SELECT count(*) FROM strava_coherent_snapshots") == [(2,)]


def test_identical_and_title_only_refresh_keep_input_fingerprint(local, monkeypatch):
    store, _, client = local
    metadata = _anchored()
    run(client([metadata], metadata, _samples()), store)
    original = current_strava_snapshot(store, 1)
    monkeypatch.setattr("coaching.strava_queue.fetch_time", lambda: "2026-01-01T00:00:00+00:00")
    _refresh(store, client(_samples()), "streams")
    refreshed = current_strava_snapshot(store, 1)
    assert refreshed["streams_fetch_id"] != original["streams_fetch_id"]
    assert refreshed["input_fingerprint"] == original["input_fingerprint"]
    assert rows(store, """SELECT count(DISTINCT acquisition_id), count(DISTINCT fetched_at),
                          count(DISTINCT external_id) FROM strava_fetches
                          WHERE component='streams'""") == [(1, 2, 1)]
    _refresh(store, client({**metadata, "name": "synthetic-edited"}), "detail")
    assert current_strava_snapshot(store, 1)["input_fingerprint"] == original["input_fingerprint"]
    assert not rows(store, "SELECT * FROM current_components WHERE component != 'summary'")


def test_detail_anchor_first_and_reversion_cannot_revive_old_streams(local):
    store, _, client = local
    metadata = _anchored()
    run(client([metadata], metadata, _samples()), store)
    changed = {**metadata, "start_date": "2025-01-01T01:01:00Z"}
    _refresh(store, client(changed), "detail")
    assert current_strava_snapshot(store, 1) is None
    _refresh(store, client(metadata), "detail")
    assert current_strava_snapshot(store, 1) is None
    _refresh(store, client(_samples()), "streams")
    assert current_strava_snapshot(store, 1)


def test_equal_lengths_without_time_anchor_do_not_produce_snapshot(local):
    store, _, client = local
    metadata = _anchored()
    run(client([metadata], metadata, {"distance": {"data": [0, 1]},
                                      "heartrate": {"data": [100, 101]}}), store)
    assert current_strava_snapshot(store, 1) is None


def test_reconciliation_restarts_blocked_window_preserving_terminal_jobs(local):
    store, _, client = local
    run(client([summary(1), summary(2)]), store, max_requests=1)
    blocked = run(client({"id": 73}, [summary(2), summary(3)]), store, max_requests=2)
    assert blocked["coverage"]["state"] == "blocked"
    assert run(client({}), store, max_requests=1)["coverage"]["window_id"] == 1
    for previous, due_response in [(1, {"id": 2}), (2, {})]:
        restart = client(due_response, [summary(1)])
        result = run(restart, store, reconcile=True, max_requests=2)
        assert restart.http.calls[1][2]["page"] == 1
        assert result["coverage"]["reconciles_window_id"] == previous
    assert rows(store, "SELECT state FROM strava_discovery ORDER BY id") == [
        ("blocked",), ("ended",), ("ended",),
    ]
    assert rows(store, "SELECT count(*) FROM source_records") == [(3,)]
    assert rows(store, "SELECT count(*) FROM strava_discovery_seen") == [(5,)]
    assert rows(store, "SELECT state, attempts FROM strava_component_jobs WHERE source_id=1 "
                       "ORDER BY component") == [("blocked", 1), ("unavailable", 1)]
    with pytest.raises(StravaCommandError):
        reset_strava_components(store, source_ids=[1, 99], components=["detail"], lock=nullcontext)
    attempts = rows(store, "SELECT attempts FROM strava_component_jobs WHERE source_id=1")
    assert attempts == [(1,), (1,)]
    result = reset_strava_components(store, source_ids=[1], components=["detail"], lock=nullcontext)
    assert (result["components"][0]["state"], result["components"][0]["attempts"]) == ("pending", 0)


def test_submicrosecond_start_anchors_are_rejected_without_changing_last_good(local):
    store, _, client = local
    first = {**_anchored(), "start_date": "2025-01-01T01:00:00.0000001Z"}
    second = {**first, "start_date": "2025-01-01T01:00:00.0000002Z"}
    result = run(client([first]), store)
    assert result["coverage"]["reason"] == "invalid_response"
    assert result["coverage"]["next_page"] == 1
    assert not rows(store, "SELECT * FROM strava_fetches")
    exact = {**first, "start_date": "2025-01-01T01:00:00.000001Z"}
    run(client([exact], second, _samples()), store)
    assert current_strava_snapshot(store, 1) is None
    reset_strava_components(store, source_ids=[1], components=["detail"], lock=nullcontext)
    sync_strava(client(exact), store, drain_only=True, lock=nullcontext)
    _refresh(store, client(_samples()), "streams")
    before = current_strava_snapshot(store, 1)
    assert before
    result = _refresh(store, client(first), "detail")
    assert result["components"][0]["reason"] == "invalid_response"
    assert current_strava_snapshot(store, 1) == before
    run(client([{**exact, "start_date": "2025-01-01T01:00:00.000002Z"}]), store)
    assert current_strava_snapshot(store, 1) is None
    assert rows(store, "SELECT anchor_generation FROM strava_fetches "
                       "WHERE component='summary' ORDER BY id") == [(1,), (2,)]
