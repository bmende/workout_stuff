from datetime import datetime, timedelta

from _evidence_support import START, payloads
from _evidence_support import store as store
from test_match_suggestions import coro, strava

from coaching.selected_evidence import EvidenceBudget, SelectedEvidence
from coaching.strava_snapshots import append_fetch

EPOCH = datetime.fromisoformat(START).timestamp()


def _coros_summary(store, label, offset=0):
    stamp = datetime.fromisoformat(START) + timedelta(seconds=offset)
    return store.upsert_source('coros', label, {}, started_at_utc=stamp.isoformat())


def _strava_anchor(store, source, role, raw, anchor):
    with store.connection() as db:
        acq = store.record_acquisition(source, role, raw, matching_inputs={}, parser_version='test',
                                       normalizer_version='test', promote=role == 'summary',
                                       connection=db)
        append_fetch(db, source, role, acq.acquisition_id, '123', raw, START, started_at=anchor)


def test_index_includes_linked_and_unlinked_and_uses_inclusive_range(store):
    before = _coros_summary(store, 'left', -30)
    after = _coros_summary(store, 'right', 30)
    _coros_summary(store, 'outside', 31)
    activity = store.create_activity('cycling', START, 100)
    with store.connection() as db:
        db.execute('INSERT INTO source_links VALUES (?, ?, ?)', (before, activity, START))
    with store.read_connection() as db:
        selected = SelectedEvidence(db)
        found = selected.nearby('coros', EPOCH, 30)
        assert found.complete and found.source_ids == (before, after)
        assert selected.nearby('coros', EPOCH, 29).source_ids == ()
        limited = selected.nearby('coros', EPOCH, 30, limit=1)
        assert limited.capped and not limited.complete and limited.source_ids == (before,)
        assert selected.budget.selected_sources == selected.budget.source_rows == 3


def test_unknown_competitor_does_not_hide_known_hits(store):
    known = _coros_summary(store, 'known')
    unknown = store.upsert_source('coros', 'unknown', {'startTime': START})
    with store.read_connection() as db:
        selected = SelectedEvidence(db)
        assert selected.project(unknown).start is None
        found = selected.nearby('coros', EPOCH, 0)
        assert found.source_ids == (known,)
        assert not found.complete and found.reason == 'unplaceable_competitor'
        distant = selected.nearby('coros', EPOCH + 5000, 0)
        assert not distant.source_ids and not distant.complete


def test_strava_without_detail_is_usable_but_conflicting_or_bad_detail_blocks(store):
    source = store.upsert_source('strava', '123', {})
    summary, detail, _ = payloads()
    _strava_anchor(store, source, 'summary', summary, START)
    with store.read_connection() as db:
        assert SelectedEvidence(db).project(source).start == EPOCH
    equivalent = '2024-12-31T19:00:00-05:00'
    _strava_anchor(store, source, 'detail', dict(detail, start_date=equivalent), START)
    with store.read_connection() as db:
        assert SelectedEvidence(db).project(source).start == EPOCH
    shifted = '2025-01-01T00:00:01+00:00'
    _strava_anchor(store, source, 'detail', dict(detail, start_date=shifted), shifted)
    with store.read_connection() as db:
        item = SelectedEvidence(db).project(source)
        assert item.start is None and 'selected_start_conflict' in item.limitations
    _strava_anchor(store, source, 'detail', dict(detail, start_date=shifted), START)
    with store.read_connection() as db:
        item = SelectedEvidence(db).project(source)
        assert item.start is None and 'selected_start_unverifiable' in item.limitations


def test_normalized_has_slim_duration_projection_and_corroborates_anchors(store):
    source, version = strava(store)
    fit = coro(store, 'selected')
    with store.read_connection() as db:
        selected = SelectedEvidence(db)
        first = selected.project(source)
        assert first is selected.project(source)
        assert first.start == EPOCH and first.normalized_id == version
        assert first.review['moving_seconds'] == 120 and first.review['timer_seconds'] is None
        assert selected.project(fit).review['timer_seconds'] == 120
        assert 'time_s' not in first.review and 'state_intervals' not in first.review
        assert selected.budget.selected_sources == 2
    store.upsert_source('coros', 'synthetic-coro-selected', {
        'labelId': 'synthetic-coro-selected', 'sportType': 2,
    }, sport='2', started_at_utc='2025-01-01T00:00:01+00:00')
    with store.read_connection() as db:
        item = SelectedEvidence(db).project(fit)
        assert item.start is None and 'selected_start_conflict' in item.limitations
        assert item.review['timer_seconds'] == 120


def test_byte_preflight_never_selects_payload_after_exhaustion(store):
    source, _ = strava(store)
    with store.read_connection() as db:
        statements = []
        db.set_trace_callback(statements.append)
        budget = EvidenceBudget(max_selected_bytes=0)
        selected = SelectedEvidence(db, budget=budget)
        item = selected.project(source)
        assert item.limitations == ('selected_evidence_budget_exhausted',)
        assert 'selected_evidence_budget_exhausted' == selected.nearby('strava', EPOCH, 0).reason
        assert budget.selected_bytes == 0 and budget.selected_sources == 1
        assert any('length(CAST(evidence_json AS BLOB))' in sql for sql in statements)
        assert not any(sql.startswith('SELECT evidence_json FROM') for sql in statements)


def test_inventory_and_distinct_sources_have_separate_bounds(store):
    first = _coros_summary(store, 'a')
    _coros_summary(store, 'b')
    with store.read_connection() as db:
        inventory = SelectedEvidence(db, budget=EvidenceBudget(max_source_rows=1))
        evidence = SelectedEvidence(db, budget=EvidenceBudget(max_selected_sources=1))
        a, b = (reader.nearby('coros', EPOCH, 0) for reader in (inventory, evidence))
        assert a.reason == 'inventory_cap' and a.source_ids == (first,)
        assert b.reason == 'selected_evidence_budget_exhausted' and b.source_ids == (first,)
        assert inventory.budget.source_rows == evidence.budget.selected_sources == 1
