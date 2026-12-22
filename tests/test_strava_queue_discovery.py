import json
from contextlib import nullcontext

import httpx
import pytest
from _strava_queue_support import AFTER, BEFORE, rows, run, summary
from _strava_queue_support import local as local

from coaching.storage import Store
from coaching.strava_commands import sync_strava
from coaching.strava_queue import STREAM_KEYS


def test_sync_resumes_truncated_window_with_equal_starts(local):
    store, _, client = local
    first = client([summary(1), summary(2)])
    result = run(first, store, max_requests=1)
    assert (result["coverage"]["state"], result["coverage"]["next_page"]) == ("partial", 2)
    assert rows(store, "SELECT count(*) FROM strava_component_jobs") == [(4,)]
    resumed = client({"id": 1}, [summary(3)])
    result = run(resumed, Store(store.path), max_requests=2)
    assert resumed.http.calls[1][2] == {"after": AFTER, "before": BEFORE, "per_page": 2, "page": 2}
    assert result["coverage"]["state"] == "ended"
    assert "not_exhaustive_or_snapshot" in result["coverage"]["limitations"]
    assert rows(store, "SELECT count(*) FROM source_records") == [(3,)]


def test_page_rollback_keeps_continuation_and_jobs_atomic(local, monkeypatch):
    store, _, client = local
    run(client([summary(1), summary(2)]), store, max_requests=1)
    original = store.upsert_source

    def fail(provider, identifier, *args, **kwargs):
        if identifier == "4":
            raise RuntimeError("injected write failure")
        return original(provider, identifier, *args, **kwargs)

    with monkeypatch.context() as context:
        context.setattr(store, "upsert_source", fail)
        with pytest.raises(RuntimeError, match="injected"):
            run(client({"id": 1}, [summary(3), summary(4)]), store, max_requests=2)
    assert rows(store, "SELECT external_id FROM source_records ORDER BY id") == [("1",), ("2",)]
    assert rows(store, "SELECT count(*) FROM strava_component_jobs") == [(4,)]
    assert rows(store, "SELECT next_page FROM strava_discovery") == [(2,)]
    retry = client({}, [summary(3), summary(4)])
    assert run(retry, Store(store.path), max_requests=2)["coverage"]["next_page"] == 3
    assert retry.http.calls[1][2]["page"] == 2
    assert rows(store, "SELECT count(*) FROM strava_component_jobs") == [(8,)]


@pytest.mark.parametrize("second", [(2, 1), (2, 3)])
def test_unprovable_discovery_progress_remains_partial(local, second):
    store, _, client = local
    run(client([summary(1), summary(2)]), store, max_requests=1)
    result = run(client({"id": 1}, [summary(n) for n in second]), store, max_requests=2)
    assert result["coverage"]["state"] == "blocked"
    assert result["coverage"]["reason"] == "offset_overlap_or_nonprogress"
    assert rows(store, "SELECT next_page FROM strava_discovery") == [(2,)]


@pytest.mark.parametrize("listing", [[], httpx.Response(400)])
def test_aged_jobs_drain_before_and_after_empty_or_failed_discovery(local, listing):
    store, _, client = local
    run(client([summary(1)]), store, max_requests=1)
    restarted = client({"id": 1}, {}, listing)
    result = run(restarted, Store(store.path), after=BEFORE, before=BEFORE + 86400, max_requests=3)
    assert [call[1] for call in restarted.http.calls] == ["1", "streams", "activities"]
    assert result["budget"]["attempts"] == 3
    assert rows(store, "SELECT state FROM strava_component_jobs ORDER BY component") == [
        ("completed",), ("unavailable",),
    ]


@pytest.mark.parametrize("listing", [[], httpx.Response(400), [summary(8), summary(9)]])
def test_reserve_and_unused_discovery_budget_go_to_aged_jobs(local, listing):
    store, _, client = local
    first = client([summary(1), summary(2)])
    run(first, store, max_requests=1)
    second = client({"id": 1}, {}, listing, {"id": 2})
    result = run(second, Store(store.path), after=AFTER + 1, max_requests=4)
    assert [call[1] for call in second.http.calls] == ["1", "streams", "activities", "2"]
    assert result["budget"]["attempts"] == 4
    states = rows(store, "SELECT state FROM strava_component_jobs ORDER BY source_id, component")
    assert states[:3] == [("completed",), ("unavailable",), ("completed",)]


def test_independent_failure_nine_keys_and_unchanged_rerun(local):
    store, _, client = local
    streams = {"time": {"data": [0, 1], "series_type": "time", "original_size": 2}}
    first = client([summary(1)], {"id": 2}, streams)
    result = run(first, store)
    assert first.http.calls[2][2] == {"keys": ",".join(STREAM_KEYS), "key_by_type": "true"}
    assert result["budget"]["samples"] == 2
    assert rows(store, """
        SELECT component, state, reason FROM strava_component_jobs ORDER BY component
    """) == [
        ("detail", "blocked", "detail_identity_mismatch"),
        ("streams", "completed", "some_requested_streams_missing"),
    ]
    [(raw, provenance)] = rows(store, """
        SELECT raw_json, provenance_json FROM component_acquisitions WHERE component='streams'
    """)
    assert json.loads(raw) == streams
    assert len(json.loads(provenance)["missing_or_empty_fields"]) == 8
    assert not rows(store, "SELECT * FROM current_components WHERE component='streams'")
    rerun = client([summary(1)])
    assert run(rerun, store)["budget"]["attempts"] == 1
    assert rows(store, "SELECT count(*) FROM component_acquisitions") == [(2,)]


@pytest.mark.parametrize("body", [b'[{"id":1,"id":2}]', b'[{"id":1,"extra":1e999}]'])
def test_invalid_json_keeps_discovery_retryable(local, body):
    store, _, client = local
    result = run(client(httpx.Response(200, content=body)), store)
    assert result["coverage"]["reason"] == "invalid_response"
    assert result["coverage"]["next_page"] == 1
    assert result["queue"] == []
    assert rows(store, "SELECT count(*) FROM source_records") == [(0,)]


def test_oversized_stream_does_not_wedge_later_jobs(local):
    store, _, client = local
    run(client([summary(1), summary(2)]), store, max_requests=1)
    first = client({"id": 1}, {"time": {"data": [0] * 2_000_001}}, {"id": 2}, {})
    result = sync_strava(first, store, lock=nullcontext, drain_only=True)
    assert result["stop_reason"] is None
    assert rows(store, """
        SELECT state, reason, acquisition_id IS NULL FROM strava_component_jobs
        WHERE component='streams' ORDER BY source_id
    """) == [("blocked", "sample_size", 1), ("unavailable", "no_requested_stream_samples", 0)]
    assert sync_strava(client(), Store(store.path), lock=nullcontext, drain_only=True)["budget"][
        "attempts"
    ] == 0


def test_resumed_short_page_with_newer_start_blocks_window(local):
    store, _, client = local

    def at(identifier, hour):
        return {**summary(identifier), "start_date": f"2025-01-01T{hour:02}:00:00Z"}

    run(client([at(1, 10), at(2, 9)]), store, max_requests=1)
    result = run(client({"id": 1}, [at(3, 11)]), Store(store.path), max_requests=2)
    assert result["coverage"]["state"] == "blocked"
    assert result["coverage"]["reason"] == "offset_timestamp_reversal"
    assert rows(store, "SELECT next_page, last_start_epoch FROM strava_discovery") == [
        (2, AFTER + 9 * 3600),
    ]
    assert rows(store, "SELECT count(*) FROM source_records") == [(3,)]
