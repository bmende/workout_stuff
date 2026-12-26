import json
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from _strava_queue_support import AFTER, BEFORE, rows, run, summary
from _strava_queue_support import local as local

from coaching import provider_jobs
from coaching.storage import Store
from coaching.strava import RequestBudget, StravaClient, StravaRateLimitError
from coaching.strava_commands import get_strava_activity, sync_strava
from coaching.sync import Scheduler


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
    assert resumed['invocation']['resumed']
    assert resumed['invocation']['bounds'] == result['invocation']['bounds']
    assert resumed['invocation']['window_id'] == result['invocation']['window_id']


@pytest.mark.parametrize('phase', ['before_discovery', 'after_discovery'])
def test_auto_link_sync_and_generation_budget(local, monkeypatch, phase):
    from coaching.auto_link import set_enabled
    from coaching.sync_outcome import qualify

    store, _, client = local
    set_enabled(store, True)
    monkeypatch.setattr('coaching.strava.time.time', lambda: 1000)
    invalid = {'unexpected': 'synthetic'}
    if phase == 'before_discovery':
        run(client([summary(1)]), store, max_requests=1)
        report = run(client(invalid, invalid, []), store, after=AFTER + 1)
    else:
        report = run(client([summary(1)], invalid, invalid), store)
    assert report['coverage']['state'] == 'ended'
    assert report['invocation']['pages_committed'] == 1
    assert report['invocation'][phase] == {'blocked': 2}
    assert not qualify([('strava', 'ok', report)])['qualified']
    assert report['automatic_linking']['stop'] == 'acquisition_not_qualified'
    assert rows(store, 'SELECT count(*) FROM auto_link_audit') == [(0,)]
    # The previous failures are now not due. They are not attempts in this invocation.
    good = run(client([]), store, after=AFTER + 2)
    assert qualify([('strava', 'ok', good)])['qualified']
    assert not qualify([('strava', 'ok', good), ('coros', 'ok', {})])['qualified']


def test_retry_cut_off_by_discovery_reservation_is_not_neutral(local, monkeypatch):
    from coaching.sync_outcome import qualify

    store, _, client = local
    monkeypatch.setattr('coaching.strava.time.time', lambda: 1000)
    run(client([summary(1)]), store, max_requests=1)
    # Leave the other component not due so the short page is the final attempted operation.
    with store.connection() as db:
        db.execute("UPDATE strava_component_jobs SET due_at=5000 WHERE component='streams'")
    failed = httpx.Response(503)
    result = run(client(failed, []), store, after=AFTER + 1, max_requests=2)
    assert result['coverage']['state'] == 'ended'
    assert result['stop_reason'] is None
    assert result['invocation']['before_discovery'] == {'interrupted_failure': 1}
    assert not qualify([('strava', 'ok', result)])['qualified']
