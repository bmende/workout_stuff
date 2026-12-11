import json
import sqlite3
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest

from coaching import provider_jobs
from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import RequestBudget, StravaClient, StravaRateLimitError
from coaching.strava_commands import (
    StravaCommandError,
    get_strava_activity,
    refresh_strava_components,
    reset_strava_components,
    sync_strava,
)
from coaching.strava_queue import STREAM_KEYS
from coaching.strava_snapshots import current_strava_snapshot
from coaching.sync import Scheduler

AFTER = 1_735_689_600
BEFORE = AFTER + 86400


def summary(number):
    return {"id": number, "start_date": "2025-01-01T01:00:00Z", "sport_type": "Run"}


class Transport:
    def __init__(self, actions):
        self.actions = iter(actions)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url.rsplit("/", 1)[-1], kwargs.get("params")))
        action = next(self.actions)
        if isinstance(action, httpx.Response):
            return action
        return httpx.Response(200, json=action)


@pytest.fixture
def local(tmp_path):
    store = Store(tmp_path / "test.sqlite3")
    store.migrate()
    tokens = TokenStore(tmp_path / "tokens.json")
    tokens.save("strava", {"access_token": "synthetic", "expires_at": 9_999_999_999})

    def client(*actions):
        return StravaClient("synthetic", "synthetic", tokens, Transport(actions))

    return store, tokens, client


def run(client, store, **kwargs):
    return sync_strava(client, store, lock=nullcontext, **{
        "after": AFTER, "before": BEFORE, "per_page": 2, **kwargs,
    })


def rows(store, sql):
    with store.connection() as db:
        return [tuple(row) for row in db.execute(sql)]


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


@pytest.mark.parametrize("prefix,usage, expected", [
    ("X-ReadRateLimit", "100,1", 1800), ("X-RateLimit", "1,1000", 86400),
])
def test_last_quota_response_is_saved_then_cooldown_blocks_resume(
    local, monkeypatch, prefix, usage, expected,
):
    store, _, client = local
    monkeypatch.setattr("coaching.strava.time.time", lambda: 1000)
    response = httpx.Response(200, json=[summary(1)], headers={
        f"{prefix}-Usage": usage, f"{prefix}-Limit": "100,1000",
    })
    first = client(response)
    result = run(first, store, per_page=1, max_pages=2)
    assert (result["persisted"], result["cooldown_until"]) == (1, expected)
    assert result["coverage"]["next_page"] == 2
    assert result["queue"] and len(first.http.calls) == 1
    restarted = client()
    assert run(restarted, Store(store.path), per_page=1)["stop_reason"] == "provider_cooldown"
    with restarted.managed(store, RequestBudget()), pytest.raises(StravaRateLimitError):
        get_strava_activity(restarted, 1, lock=nullcontext)
    assert not restarted.http.calls


def test_refresh_and_retry_consume_real_attempts_and_auth_stops_both(local):
    store, tokens, client = local
    tokens.save("strava", {"access_token": "expired", "refresh_token": "old", "expires_at": 0})
    first = client(
        {"access_token": "rotated", "refresh_token": "new", "expires_at": 9_999_999_999},
        httpx.Response(503),
    )
    result = run(first, store, max_requests=2)
    assert [call[0] for call in first.http.calls] == ["POST", "GET"]
    assert result["stop_reason"] == "request_budget"
    assert tokens.get("strava")["refresh_token"] == "new"
    second = client([summary(1)], httpx.Response(401))
    result = run(second, store)
    assert result["stop_reason"] == "authentication"
    assert len(second.http.calls) == 2
    assert rows(store, "SELECT attempts FROM strava_component_jobs") == [(0,), (0,)]


def test_final_component_commits_and_429_does_not_sleep(local, monkeypatch):
    store, _, client = local
    monkeypatch.setattr("coaching.strava.time.time", lambda: 1000)
    monkeypatch.setattr("coaching.strava.time.sleep", lambda _: pytest.fail("unexpected sleep"))
    first = client([summary(1)], httpx.Response(429, headers={"Retry-After": "900"}))
    assert run(first, store)["cooldown_until"] == 1900
    assert len(first.http.calls) == 2
    monkeypatch.setattr("coaching.strava.time.time", lambda: 1901)
    streams = {"time": {"data": [0, 1]}}
    final = httpx.Response(200, json=streams, headers={
        "X-ReadRateLimit-Usage": "100,1", "X-ReadRateLimit-Limit": "100,1000",
    })
    result = sync_strava(client({"id": 1}, final), store, lock=nullcontext, drain_only=True)
    assert result["coverage"]["state"] == "not_requested"
    assert result["cooldown_until"] == 2700
    assert rows(store, "SELECT state FROM strava_component_jobs") == [("completed",)] * 2
    assert rows(store, "SELECT count(*) FROM component_acquisitions") == [(3,)]


@pytest.mark.parametrize("body", [b'[{"id":1,"id":2}]', b'[{"id":1,"extra":1e999}]'])
def test_invalid_json_keeps_discovery_retryable(local, body):
    store, _, client = local
    result = run(client(httpx.Response(200, content=body)), store)
    assert result["coverage"]["reason"] == "invalid_response"
    assert result["coverage"]["next_page"] == 1
    assert result["queue"] == []
    assert rows(store, "SELECT count(*) FROM source_records") == [(0,)]


@pytest.mark.parametrize("reserve", [False, True])
def test_one_attempt_503_yields_to_next_due_job(local, monkeypatch, reserve):
    store, _, client = local
    monkeypatch.setattr("coaching.strava.time.time", lambda: 1000)
    run(client([summary(1), summary(2)]), store, max_requests=1)
    error = httpx.Response(503, headers={"Content-Encoding": "gzip"})
    if reserve:
        first = client(error, [])
        run(first, store, after=AFTER + 1, max_requests=2)
        assert [call[1] for call in first.http.calls] == ["1", "activities"]
    else:
        result = sync_strava(
            client(error), store, lock=nullcontext, drain_only=True, max_requests=1,
        )
        assert result["stop_reason"] == "request_budget"
    next_client = client(error)
    sync_strava(next_client, Store(store.path), lock=nullcontext, drain_only=True, max_requests=1)
    assert next_client.http.calls[0][1] == "streams"
    assert rows(store, """
        SELECT component, state, reason, attempts, due_at FROM strava_component_jobs
        WHERE source_id=1 ORDER BY component
    """) == [(kind, "retry", "provider_error", 1, 1300) for kind in ("detail", "streams")]


def test_one_attempt_503_eventually_exhausts_job(local, monkeypatch):
    store, _, client = local
    now = [1000]
    monkeypatch.setattr("coaching.strava.time.time", lambda: now[0])
    run(client([summary(1)]), store, max_requests=1)
    first = client({})
    run(first, store, after=AFTER + 1, max_requests=1)  # Block detail on invalid ID.
    for attempt in range(1, 6):
        current = client(httpx.Response(503))
        sync_strava(current, Store(store.path), lock=nullcontext, drain_only=True, max_requests=1)
        assert current.http.calls[0][1] == "streams"
        [(state, tries, due)] = rows(store, """
            SELECT state, attempts, due_at FROM strava_component_jobs WHERE component='streams'
        """)
        assert (state, tries) == ("exhausted" if attempt == 5 else "retry", attempt)
        now[0] = due + 1
    final = sync_strava(client(), store, lock=nullcontext, drain_only=True)
    assert final["budget"]["attempts"] == 0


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


def test_remaining_sample_budget_defers_job_until_fresh_run(local, monkeypatch):
    store, _, client = local
    now = [1000]
    monkeypatch.setattr("coaching.strava.time.time", lambda: now[0])
    monkeypatch.setattr("coaching.strava.MAX_SAMPLES", 3)
    run(client([summary(1), summary(2), summary(3)]), store, per_page=3, max_requests=1)
    two = {"time": {"data": [0, 1]}}
    one = {"time": {"data": [0]}}
    first = client({"id": 1}, two, {"id": 2}, two, {"id": 3}, one)
    result = sync_strava(first, store, lock=nullcontext, drain_only=True)
    assert result["budget"]["samples"] == 3
    assert rows(store, """
        SELECT state, reason, attempts FROM strava_component_jobs
        WHERE component='streams' ORDER BY source_id
    """) == [("completed", "some_requested_streams_missing", 1), ("retry", "sample_budget", 0),
             ("completed", "some_requested_streams_missing", 1)]
    now[0] += 301
    sync_strava(client(two), Store(store.path), lock=nullcontext, drain_only=True)
    completed = rows(store, "SELECT count(*) FROM strava_component_jobs WHERE state='completed'")
    assert completed == [(6,)]


@pytest.mark.parametrize("status", [401, 403])
def test_compressed_auth_error_leaves_jobs_recoverable(local, status):
    store, _, client = local

    class UnreadableBody(httpx.SyncByteStream):
        def __iter__(self):
            pytest.fail("auth error body must not be read")

    def handle(request):
        if request.url.path.endswith("/activities"):
            return httpx.Response(200, json=[summary(1)])
        return httpx.Response(status, headers={"Content-Encoding": "gzip"}, stream=UnreadableBody())

    _, tokens, _ = local
    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        result = run(StravaClient("synthetic", "synthetic", tokens, http), store)
    assert result["provider_failure"] == "authentication"
    assert result["budget"]["attempts"] == 2
    assert rows(store, "SELECT attempts FROM strava_component_jobs") == [(0,), (0,)]
    sync_strava(client({"id": 1}, {}), Store(store.path), lock=nullcontext, drain_only=True)
    assert rows(store, "SELECT state FROM strava_component_jobs ORDER BY component") == [
        ("completed",), ("unavailable",),
    ]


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


@pytest.mark.parametrize("case", ["auth", "cooldown", "discovery_error", "page_cap"])
def test_scheduler_reports_strava_provider_outcomes(local, monkeypatch, case):
    store, _, client = local
    end = datetime.fromtimestamp(BEFORE, UTC)
    monkeypatch.setattr("coaching.strava.time.time", end.timestamp)
    page = [summary(n) for n in range(1, 21)]
    if case == "auth":
        actions, persisted, reason = [httpx.Response(401)], 0, "authentication"
    elif case == "discovery_error":
        actions, persisted, reason = [httpx.Response(503)] * 3, 0, "provider_error"
    elif case == "cooldown":
        final = httpx.Response(200, json=page, headers={
            "X-ReadRateLimit-Usage": "100,1000", "X-ReadRateLimit-Limit": "100,1000",
        })
        actions, persisted, reason = [final], 20, "provider_cooldown"
    else:
        actions = [page, *[value for n in range(1, 21) for value in ({"id": n}, {})]]
        persisted, reason = 20, None
    injected = client(*actions)
    monkeypatch.setattr(provider_jobs, "StravaClient", lambda *args: injected)
    settings = SimpleNamespace(
        strava_client_id="synthetic", strava_client_secret="synthetic",
        token_path=store.path.parent / "tokens.json", data_dir=store.path.parent,
    )
    scheduler = Scheduler(store, store.path.parent / ".writer.lock", clock=lambda: end)
    scheduler.set_enabled("strava", True)  # Temporary fixture DB only.
    jobs = provider_jobs.provider_jobs(settings, store, clock=lambda: end)
    outcome = scheduler.run_due(jobs, include_reports=True)["strava"]
    report = outcome["report"]
    assert outcome["outcome"] == ("failed" if reason else "ok")
    assert report["provider_failure"] == reason
    assert report["persisted"] == persisted
    assert report["coverage"]["state"] == "partial"
    state = scheduler.status()["strava"]
    assert state["report"] == report
    assert state["last_outcome"] == outcome["outcome"]
    assert state["retry_count"] == int(reason is not None)
    if reason:
        assert state["next_due_at"] is None
        delay = timedelta(days=1) if case == "cooldown" else timedelta(minutes=5)
        assert state["retry_after_at"] == (end + delay).isoformat()
        assert scheduler.run_due(jobs) == {"strava": "not_due"}
    else:
        assert state["retry_after_at"] is None


@pytest.mark.parametrize("failure", ["provider_error", "transport_error"])
def test_scheduler_reports_refresh_failure_after_committed_discovery(local, monkeypatch, failure):
    store, tokens, _ = local
    end = datetime.fromtimestamp(BEFORE, UTC)
    now = [end.timestamp()]
    monkeypatch.setattr("coaching.strava.time.time", lambda: now[0])
    tokens.save("strava", {
        "access_token": "synthetic", "refresh_token": "synthetic-refresh",
        "expires_at": now[0] + 120,
    })
    calls = []

    def handle(request):
        calls.append((request.method, request.url.path))
        if request.method == "GET":
            now[0] += 121
            return httpx.Response(200, json=[summary(1)])
        if failure == "transport_error":
            raise httpx.ConnectError("synthetic transport diagnostic")
        return httpx.Response(503, text="synthetic response diagnostic")

    settings = SimpleNamespace(
        strava_client_id="synthetic", strava_client_secret="synthetic",
        token_path=store.path.parent / "tokens.json", data_dir=store.path.parent,
    )
    scheduler = Scheduler(store, store.path.parent / ".writer.lock", clock=lambda: end)
    scheduler.set_enabled("strava", True)  # Temporary fixture DB only.
    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        injected = StravaClient("synthetic", "synthetic", tokens, http)
        monkeypatch.setattr(provider_jobs, "StravaClient", lambda *args: injected)
        jobs = provider_jobs.provider_jobs(settings, store, clock=lambda: end)
        outcome = scheduler.run_due(jobs, include_reports=True)["strava"]
        assert scheduler.run_due(jobs) == {"strava": "not_due"}
    assert calls == [("GET", "/api/v3/athlete/activities"), ("POST", "/oauth/token")]
    assert outcome["outcome"] == "failed"
    report = outcome["report"]
    assert report["stop_reason"] == report["provider_failure"] == failure
    assert report["budget"]["attempts"] == 2
    assert report["persisted"] == 1 and report["coverage"]["state"] == "ended"
    assert "synthetic" not in json.dumps(outcome)
    assert rows(store, "SELECT component FROM component_acquisitions") == [("summary",)]
    assert rows(store, "SELECT state, attempts, reason FROM strava_component_jobs") == [
        ("pending", 0, None), ("pending", 0, None),
    ]
    state = scheduler.status()["strava"]
    assert state["last_outcome"] == "failed" and state["retry_count"] == 1
    assert state["retry_after_at"] == (end + timedelta(minutes=5)).isoformat()
    assert state["next_due_at"] is None and state["report"] == report


@pytest.mark.parametrize("case", ["refresh_503", "refresh_transport", "budget", "plain_503"])
def test_scheduler_classifies_refresh_failure_during_detail_retry(local, monkeypatch, case):
    store, tokens, _ = local
    end = datetime.fromtimestamp(BEFORE, UTC)
    now = [end.timestamp()]
    monkeypatch.setattr("coaching.strava.time.time", lambda: now[0])
    tokens.save("strava", {
        "access_token": "synthetic", "refresh_token": "synthetic-refresh",
        "expires_at": now[0] + 120,
    })
    listing, detail, streams, refresh = (
        ("GET", "/api/v3/athlete/activities"), ("GET", "/api/v3/activities/1"),
        ("GET", "/api/v3/activities/1/streams"), ("POST", "/oauth/token"),
    )
    calls = []

    def handle(request):
        call = request.method, request.url.path
        calls.append(call)
        if call == listing:
            return httpx.Response(200, json=[summary(1)])
        if call == detail:
            if case != "plain_503":
                now[0] += 121
            return httpx.Response(503)
        if call == streams and case == "plain_503":
            return httpx.Response(200, json={})
        if call == refresh and case == "refresh_transport":
            raise httpx.ConnectError("synthetic transport diagnostic")
        if call == refresh and case == "refresh_503":
            return httpx.Response(503, text="synthetic response diagnostic")
        pytest.fail("unexpected provider request")

    scheduler = Scheduler(store, store.path.parent / ".writer.lock", clock=lambda: end)
    scheduler.set_enabled("strava", True)  # Temporary fixture DB only.
    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        injected = StravaClient("synthetic", "synthetic", tokens, http)
        outcome = scheduler.run_due({"strava": lambda: run(
            injected, store, max_requests=2 if case == "budget" else 60,
        )}, include_reports=True)["strava"]
    expected = {"refresh_503": "provider_error", "refresh_transport": "transport_error"}.get(case)
    assert outcome["outcome"] == ("failed" if expected else "ok")
    report = outcome["report"]
    assert report["provider_failure"] == expected
    assert report["stop_reason"] == ("request_budget" if case == "budget" else expected)
    expected_calls = [listing, detail]
    if expected:
        expected_calls += [refresh]
    elif case == "plain_503":
        expected_calls += [detail, detail, streams]
    assert calls == expected_calls
    assert report["budget"]["attempts"] == len(calls)
    assert report["persisted"] == 1 and report["coverage"]["state"] == "ended"
    assert "synthetic" not in json.dumps(report)
    assert rows(store, """
        SELECT state, attempts, reason, due_at FROM strava_component_jobs
        WHERE component='detail'
    """) == [("retry", 1, "provider_error", end.timestamp() + 300)]
    [(state, attempts)] = rows(store, """
        SELECT state, attempts FROM strava_component_jobs WHERE component='streams'
    """)
    assert (state, attempts) == (("unavailable", 1) if case == "plain_503" else ("pending", 0))
    status = scheduler.status()["strava"]
    assert status["report"] == report and status["retry_count"] == int(expected is not None)
    assert status["retry_after_at"] == (
        (end + timedelta(minutes=5)).isoformat() if expected else None
    )


def test_scheduler_retains_coverage_and_resumes_fixed_bounds(local, monkeypatch):
    store, _, client = local
    first = client([summary(n) for n in range(1, 21)])
    end = datetime.fromtimestamp(BEFORE, UTC)
    current = [end]
    box = [first]
    monkeypatch.setattr(provider_jobs, "StravaClient", lambda *a: box[0])
    settings = SimpleNamespace(
        strava_client_id="synthetic", strava_client_secret="synthetic",
        token_path=store.path.parent / "tokens.json", data_dir=store.path.parent,
    )
    callback = provider_jobs.provider_jobs(settings, store, clock=lambda: current[0])["strava"]
    first.http.actions = iter([next(first.http.actions), httpx.Response(401)])
    result = callback()
    assert result["coverage"]["state"] == "partial"
    assert result["queue"] and result["summaries"] == 20
    current[0] += timedelta(days=1)
    # Due work takes 30 slots first, then discovery resumes at page 2.
    box[0] = client(*[item for n in range(1, 16) for item in ({"id": n}, {})], [],
                    *[item for n in range(16, 21) for item in ({"id": n}, {})])
    resumed = callback()
    assert resumed["coverage"]["requested_bounds"] == result["coverage"]["requested_bounds"]
    assert box[0].http.calls[30][2]["page"] == 2
    assert resumed["coverage"]["state"] == "ended"


def _anchored(number=71):
    return {**summary(number), "elapsed_time": 10, "name": "synthetic-private-title"}


def _samples():
    return {"time": {"data": [3, 10]}, "heartrate": {"data": [100, 105]}}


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


def test_cli_refresh_validates_before_request_and_reports_budget(local, monkeypatch, capsys):
    from coaching.cli import main

    store, _, client = local
    metadata = _anchored(987654321)
    run(client([metadata], metadata, _samples()), store)
    other = store.upsert_source("coros", "synthetic-provider-id", {})
    monkeypatch.setenv("STRAVA_CLIENT_ID", "synthetic")
    monkeypatch.setenv("STRAVA_CLIENT_SECRET", "synthetic")
    injected = client(metadata)
    monkeypatch.setattr("coaching.strava.StravaClient", lambda *a: injected)
    monkeypatch.setattr("coaching.cli.Store", lambda path: store)
    cmd = ["--data-dir", str(store.path.parent / "cli"), "strava", "refresh",
           "--source-id", "1", "--component", "detail"]
    baseline = rows(store, "SELECT * FROM strava_component_jobs")
    assert main([*cmd, "--source-id", str(other)]) == 1
    assert main([*cmd, "--max-requests", "0"]) == 1
    assert rows(store, "SELECT * FROM strava_component_jobs") == baseline
    assert not injected.http.calls
    assert "synthetic-provider-id" not in capsys.readouterr().err

    with store.connection() as db:
        db.execute("""CREATE TRIGGER reject_test_refresh BEFORE UPDATE ON strava_component_jobs
                      WHEN NEW.component='streams' BEGIN
                      SELECT RAISE(ABORT, 'synthetic-sensitive-storage-diagnostic'); END""")
    both = [*cmd, "--component", "streams", "--max-requests", "1"]
    assert main(both) == 1
    assert not injected.http.calls
    assert rows(store, "SELECT * FROM strava_component_jobs") == baseline
    assert "synthetic-sensitive-storage-diagnostic" not in capsys.readouterr().err
    with store.connection() as db:
        db.execute("DROP TRIGGER reject_test_refresh")
    assert main(both) == 0
    output = capsys.readouterr().out
    assert "987654321" not in output and "synthetic-private-title" not in output
    report = json.loads(output)
    assert report["budget"]["attempts"] == 1
    assert [job["state"] for job in report["components"]] == ["completed", "pending"]
    assert all(job["last_good_fetch_id"] for job in report["components"])
    assert len(injected.http.calls) == 1


def test_schema_7_keeps_schema_6_jobs_without_inventing_fetches(tmp_path, monkeypatch):
    from coaching import storage

    store = Store(tmp_path / "upgrade.sqlite3")
    with monkeypatch.context() as patch:
        patch.setattr(storage, "SCHEMA_VERSION", 6)
        store.migrate()
    source_id = store.upsert_source("strava", "71", _anchored())
    detail = store.record_acquisition(
        source_id, "detail", _anchored(), matching_inputs={}, parser_version="strava-queue-v1",
        normalizer_version="raw-only-v1", promote=False,
    )
    with store.connection() as db:
        db.execute("""INSERT INTO strava_component_jobs
                      VALUES (?, 'detail', 'completed', 3, 123, NULL, ?)""",
                   (source_id, detail.acquisition_id))
    store.migrate()
    store.migrate()
    jobs = rows(store, "SELECT state, attempts, acquisition_id, maintenance_action "
                       "FROM strava_component_jobs")
    assert jobs == [("completed", 3, detail.acquisition_id, None)]
    assert rows(store, "SELECT count(*) FROM strava_fetches") == [(0,)]
    assert current_strava_snapshot(store, source_id) is None


_FETCH_COPY = """source_id, component, acquisition_id, fetched_at, external_id,
                anchor_json, anchor_generation, evidence_sha256, summary_fetch_id,
                detail_fetch_id, time_end_seconds"""
_SNAPSHOT_COPY = "source_id, summary_fetch_id, detail_fetch_id, streams_fetch_id, input_fingerprint"


@pytest.mark.parametrize("recursive", [0, 1])
def test_fetch_and_snapshot_replacement_guards(local, recursive):
    from coaching.strava_snapshots import _snapshot

    store, _, client = local
    meta = _anchored()
    run(client([meta], meta, _samples()), store)
    with store.connection() as db:
        db.execute(f"PRAGMA recursive_triggers={recursive}")
        for table, columns, field, changed in (
            ("strava_fetches", _FETCH_COPY, "fetched_at", "'changed'"),
            ("strava_coherent_snapshots", _SNAPSHOT_COPY, "input_fingerprint", "'changed'"),
        ):
            before = db.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()
            for alias in ("id", "rowid", "_rowid_", "oid"):
                with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                    db.execute(f"INSERT OR REPLACE INTO {table}({alias}, {columns}) "
                               f"SELECT id, {columns.replace(field, changed)} FROM {table}")
            if table == "strava_coherent_snapshots":
                with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                    db.execute(f"INSERT OR REPLACE INTO {table}({columns}) "
                               f"SELECT {columns.replace(field, changed)} FROM {table}")
                # A new tuple with valid roles exercises the -1 guard, not the tuple guard.
                detail = db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}) "
                                    f"SELECT {_FETCH_COPY} FROM strava_fetches "
                                    "WHERE component='detail' RETURNING id").fetchone()[0]
                values = columns.replace("detail_fetch_id", str(detail))
            else:
                values = columns
            with pytest.raises(sqlite3.IntegrityError, match="-1 is reserved"):
                db.execute(f"INSERT OR REPLACE INTO {table}(rowid, {columns}) "
                           f"SELECT -1, {values} FROM {table} LIMIT 1")
            assert db.execute(f"SELECT * FROM {table} ORDER BY id").fetchall() == before
        _snapshot(db, 1)
        assert db.execute("SELECT count(*) FROM strava_coherent_snapshots").fetchone()[0] == 1


def test_fetch_allocator_avoids_implicit_minus_one(local):
    store, _, client = local
    meta = _anchored()
    run(client([meta]), store, max_requests=1)
    # Exercise the allocator against a synthetic database with a negative high-water mark.
    with store.connection() as db:
        db.execute("DROP TRIGGER strava_fetches_no_update")
        db.execute("PRAGMA defer_foreign_keys=ON")
        db.execute("UPDATE strava_fetches SET id=-2")
        db.execute("UPDATE strava_last_good_fetches SET fetch_id=-2")
    sync_strava(client(meta, _samples()), store, lock=nullcontext, drain_only=True)
    assert rows(store, "SELECT id FROM strava_fetches ORDER BY id") == [(-2,), (1,), (2,)]
    assert current_strava_snapshot(store, 1)


def test_fetch_and_snapshot_references_enforce_roles(local):
    from coaching.strava_snapshots import _snapshot

    store, _, client = local
    meta = _anchored()
    run(client([meta], meta, _samples()), store)
    current = current_strava_snapshot(store, 1)
    with store.connection() as db:
        for column, foreign_role in (("summary", "detail"), ("detail", "summary")):
            values = _FETCH_COPY.replace(
                f"{column}_fetch_id", str(current[f"{foreign_role}_fetch_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}) SELECT {values} "
                           "FROM strava_fetches WHERE component='streams'")
        for column, foreign_role in (("summary", "detail"), ("detail", "streams"),
                                     ("streams", "summary")):
            values = _SNAPSHOT_COPY.replace(
                f"{column}_fetch_id", str(current[f"{foreign_role}_fetch_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                db.execute(f"INSERT INTO strava_coherent_snapshots({_SNAPSHOT_COPY}) "
                           f"SELECT {values} FROM strava_coherent_snapshots")
        with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
            db.execute(f"INSERT INTO strava_fetches({_FETCH_COPY}, summary_role) "
                       f"SELECT {_FETCH_COPY}, 'detail' FROM strava_fetches "
                       "WHERE component='streams'")
    # Simulate a malformed externally written stream observation with FKs disabled.
    with store.connection() as db:
        db.execute("PRAGMA foreign_keys=OFF")
        values = _FETCH_COPY.replace("summary_fetch_id,\n                detail_fetch_id",
                                     "detail_fetch_id, summary_fetch_id")
        swapped = db.execute(
            f"INSERT INTO strava_fetches({_FETCH_COPY}) SELECT {values} "
            "FROM strava_fetches WHERE component='streams' RETURNING id",
        ).fetchone()
        db.execute(
            "UPDATE strava_last_good_fetches SET fetch_id=? WHERE component='streams'", swapped,
        )
    with store.connection() as db:
        _snapshot(db, 1)
    assert current_strava_snapshot(store, 1) is None
    assert rows(store, "SELECT count(*) FROM strava_coherent_snapshots") == [(1,)]


@pytest.mark.parametrize("secret_kind", ["directory", "insecure_file"])
def test_cli_reset_does_not_load_credentials(local, tmp_path, monkeypatch, capsys, secret_kind):
    from coaching.cli import main

    store, _, client = local
    run(client([summary(1)], {"id": 1}, {}), store)
    monkeypatch.setattr("coaching.cli.Store", lambda path: store)
    secrets = tmp_path / "synthetic-sensitive-secrets"
    if secret_kind == "directory":
        secrets.mkdir()
    else:
        secrets.write_text("[strava]\nclient_secret = 'synthetic'\n")
        secrets.chmod(0o644)
    monkeypatch.setenv("COACHING_SECRETS_PATH", str(secrets))
    assert main(["strava", "reset", "--source-id", "1", "--component", "streams"]) == 0
    output = capsys.readouterr()
    assert not output.err
    assert json.loads(output.out)["components"][0]["state"] == "pending"


@pytest.mark.parametrize("command", [
    ["strava", "reset", "--source-id", "1", "--component", "streams"],
    ["strava", "refresh", "--source-id", "1", "--component", "streams"],
    ["strava", "reconcile", "--start", "2025-01-01", "--end", "2025-01-01"],
])
@pytest.mark.parametrize("stage", ["config", "initialize", "migrate"])
def test_cli_maintenance_bootstrap_errors_are_sanitized(tmp_path, monkeypatch, capsys,
                                                        command, stage):
    from coaching.cli import main

    private_path = tmp_path / "synthetic-sensitive-bootstrap"
    if stage == "config":
        private_path.mkdir()
        monkeypatch.setenv("COACHING_CONFIG_PATH", str(private_path))
    elif stage == "initialize":
        private_path.touch()
        monkeypatch.setenv("COACHING_DATA_DIR", str(private_path))
    else:
        def fail_migration(self):
            raise sqlite3.OperationalError(str(private_path))

        monkeypatch.setattr(Store, "migrate", fail_migration)
    assert main(command) == 1
    output = capsys.readouterr()
    assert not output.out
    assert output.err == "Strava maintenance failed: local configuration or storage unavailable\n"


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
