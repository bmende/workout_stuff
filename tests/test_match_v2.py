import json

import pytest
from _evidence_support import START, snapshot, stream
from _evidence_support import store as store
from test_match_suggestions import coro, promote_summary, results, strava

from coaching.acquisition_storage import json_text
from coaching.evidence_service import build_evidence
from coaching.match_decisions import review
from coaching.match_output import current_listing, show
from coaching.match_rules import compare
from coaching.match_service import MatchError, _assess, _metadata
from coaching.match_work_schema import generation
from coaching.review_text import match_text


def test_strava_sport_disagreement_vetoes_and_stales_preview(store):
    meta = dict(id=123, start_date=START, elapsed_time=120, moving_time=120, distance=600)
    source = store.upsert_source('strava', '123', meta)
    candidate = coro(store, 'no-trace', trace=False, subtype='generic')
    streams = {'time': stream(list(range(121)))}

    # Neither missing sport nor missing subtype is a veto.
    ref = snapshot(store, source, meta, meta, streams)
    missing = build_evidence(store, source, strava_snapshot_id=ref)
    before = results(store, source)[candidate]
    assert before['confidence'] == 'high' and not before['contradictions']
    assert 'unknown_sport' in before['limitations'] and 'unknown_subtype' in before['limitations']
    token = review(store, 'confirm', before['id'])['preview_token']

    ref = snapshot(store, source, dict(meta, sport_type='Run'),
                   dict(meta, sport_type='Ride'), streams)
    conflict = build_evidence(store, source, strava_snapshot_id=ref)
    assert conflict.fingerprint == missing.fingerprint
    assert show(store, before['id'])['decision']['status'] == 'reassessment_required'
    with pytest.raises(MatchError, match='stale'):
        review(store, 'confirm', before['id'], apply=token)
    row = results(store, source)[candidate]
    assert row['residuals']['utc_start_s'] == row['residuals']['utc_end_s'] == 0
    assert row['eligibility'] == 'ineligible' and row['confidence'] == 'low'
    assert row['contradictions'] == ['conflicting_strava_sport']
    text = match_text(show(store, row['id'], text_details=True))
    assert 'Strava summary and detail disagree on sport or subtype' in text
    with pytest.raises(MatchError, match='Hard conflicts'):
        review(store, 'confirm', row['id'])


def test_current_match_status_reports_unusable_detail_fallback(store):
    source, _ = strava(store)
    candidate = coro(store, 'malformed', malformed=True)
    promote_summary(store, candidate, 'coros', 'synthetic-coro-malformed', started_at_utc=START)
    with store.connection() as db:
        db.execute('DELETE FROM match_work WHERE source_id IN (?, ?)', (source, candidate))
        _assess(db, source, publish_generation=generation(db))
    row, = current_listing(store, text_details=True)['assessments']
    assert row['candidate_normalized_id'] and row['candidate_summary_id']
    evidence = {item['source_id']: item['status'] for item in row['evidence']}
    assert evidence == {source: 'detailed', candidate: 'normalized_evidence_unusable'}


def moving_conflict(store):
    # 20 paused edges and one unknown transition leave at most 100 moving seconds.
    meta = dict(id=123, sport_type='Ride', start_date=START, elapsed_time=120,
                moving_time=119, distance=600, trainer=False)
    source = store.upsert_source('strava', '123', meta)
    streams = dict(time=stream(list(range(121))), moving=stream([True] * 100 + [False] * 21),
                   distance=stream([5 * i for i in range(121)]), heartrate=stream([120] * 121))
    ref = snapshot(store, source, meta, meta, streams)
    build_evidence(store, source, strava_snapshot_id=ref)
    return source


@pytest.mark.parametrize(('fit_excess', 'strava_conflict'), [(.09, False), (.75, True)])
def test_retained_states_compare_samples_without_changing_training_state(
    store, fit_excess, strava_conflict
):
    source = moving_conflict(store) if strava_conflict else strava(store)[0]
    pause = int(strava_conflict)
    timer = 120 - pause + fit_excess
    candidate = coro(store, 'conflict', subtype='generic', timer=timer,
                     elapsed=max(120, timer), end_pause=pause)
    query = 'SELECT id, evidence_json FROM normalized_evidence_versions ORDER BY id'
    with store.connection() as db:
        before = [tuple(row) for row in db.execute(query)]
    row = results(store, source)[candidate]
    assert row['confidence'] == 'high' and row['support'] == ['close_utc_bounds']
    assert 'candidate_fit_timer_duration_conflict' in row['limitations']
    assert ('source_strava_moving_time_conflict' in row['limitations']) is strava_conflict
    for channel in ('distance_progression', 'heart_rate'):
        metric = row['coverage'][channel]
        assert metric['basis'] == 'unverified_recorded_state'
        assert metric['performed'] and metric['status'] == 'compared'
        assert metric['compared_seconds'] == (90 if strava_conflict else 120)
        assert metric['median_abs_residual'] == metric['p75_abs_residual'] == 0
        assert bool(metric['exclusions']['non_active_state_edges']) is strava_conflict
    text = match_text(show(store, row['id'], text_details=True))
    assert 'Unverified recorded state (identity only)' in text
    assert 'FIT timer total disagrees' in text
    with store.connection() as db:
        assert [tuple(row) for row in db.execute(query)] == before
    for _, payload in (before if strava_conflict else before[-1:]):
        evidence = json.loads(payload)
        assert evidence['matching']['state_intervals'] == [[0, 120, 'unknown']]
        assert evidence['coverage']['hr']['active_seconds'] == 0


def test_retained_states_expose_veto_even_with_tight_timing(store):
    source = moving_conflict(store)
    candidate = coro(store, 'corrupt', different=True, timer=119.75, end_pause=1)
    row = results(store, source)[candidate]
    assert row['residuals']['utc_start_s'] == row['residuals']['utc_end_s'] == 0
    assert row['eligibility'] == 'ineligible' and row['confidence'] == 'low'
    assert row['contradictions'] == ['conflicting_distance_progression', 'conflicting_heart_rate']
    assert all(metric['performed'] for metric in row['coverage'].values())
    with pytest.raises(MatchError, match='Hard conflicts'):
        review(store, 'confirm', row['id'])


def test_missing_trace_can_be_high_but_competitors_still_cap(store):
    source, _ = strava(store)
    candidate = coro(store, 'no-trace', trace=False, subtype='generic')
    row = results(store, source)[candidate]
    assert row['confidence'] == 'high' and not row['provisional']
    for metric in row['coverage'].values():
        assert metric['status'] == 'missing_trace' and not metric['performed']
        assert metric['compared_seconds'] == 0
        assert metric['median_abs_residual'] is metric['p75_abs_residual'] is None
    incompatible = coro(store, 'different-sport', sport='running', trace=False, subtype='generic')
    assert results(store, source)[incompatible]['contradictions'] == ['different_sports']
    other = coro(store, 'no-trace-other', trace=False)
    rows = results(store, source)
    assert rows[candidate]['confidence'] == rows[other]['confidence'] == 'medium'
    capped, = results(store, source, limit=1).values()
    assert capped['candidate_cap_reached'] and capped['confidence'] == 'medium'


@pytest.mark.parametrize(('start', 'end', 'trusted', 'confidence'), [
    (100, 200, True, 'high'), (120, 220, True, 'high'), (120, 221, True, 'medium'),
    (121, 221, True, 'low'), (100, 200, False, 'medium'), (100, None, False, 'low'),
    (None, 200, False, 'low'),
])
def test_timing_is_one_gate(start, end, trusted, confidence):
    a = dict(_metadata(start=100, end=200, elapsed=100), trusted_bounds=True)
    b = dict(_metadata(start=start, end=end, elapsed=100), trusted_bounds=trusted)
    result = compare(a, b, (None, None))
    assert result['confidence'] == confidence
    assert ('close_utc_bounds' in result['support']) is (confidence == 'high')


@pytest.mark.parametrize(('elapsed', 'distance', 'reason'), [
    (240, 600, 'large_elapsed_s_residual'), (100, 901, 'large_total_distance_m_residual'),
])
def test_material_metadata_conflict_vetoes_timing(elapsed, distance, reason):
    a = dict(_metadata(start=0, end=100, elapsed=100, distance=600), trusted_bounds=True)
    b = dict(_metadata(start=0, end=100, elapsed=elapsed, distance=distance), trusted_bounds=True)
    result = compare(a, b, (None, None))
    assert result['eligibility'] == 'ineligible' and reason in result['contradictions']


def test_recorded_state_only_change_invalidates_preview(store):
    source = moving_conflict(store)
    candidate = coro(store, 'change-state', timer=119.75, end_pause=1)
    before = results(store, source)[candidate]
    token = review(store, 'confirm', before['id'])['preview_token']
    with store.connection() as db:
        row = db.execute('''SELECT evidence_json FROM normalized_evidence_versions
                            WHERE id=?''', (before['candidate_normalized_id'],)).fetchone()
        payload = json.loads(row[0])
        payload['source_state_intervals'] = [[0, 80, 'active'], [80, 120, 'paused']]
        db.execute('''INSERT INTO normalized_evidence_versions
                      (source_id, coros_fit_acquisition_id, parser_version, rules_version,
                       matching_fingerprint, evidence_json, context_json)
                      SELECT source_id, coros_fit_acquisition_id, 'new-fixture-parser',
                             rules_version, matching_fingerprint, ?, context_json
                      FROM normalized_evidence_versions WHERE id=?''',
                   (json_text(payload), before['candidate_normalized_id']))
    assert show(store, before['id'])['decision']['status'] == 'reassessment_required'
    with pytest.raises(MatchError, match='stale'):
        review(store, 'confirm', before['id'], apply=token)
    after = results(store, source)[candidate]
    assert after['id'] != before['id'] and after['coverage']['heart_rate']['compared_seconds'] == 80


def test_identity_windows_do_not_bridge_bad_edges_or_mismatched_utc_endpoints():
    def input_with_samples(times, states, null_at=None):
        return dict(_metadata(start=0, end=100, elapsed=100), trusted_bounds=True,
                    time_s=times, state_intervals=[[0, 100, 'unknown']],
                    identity_state_intervals=states,
                    hr_series_bpm=[None if t == null_at else 120 for t in times])

    a = input_with_samples([0, 8, 18, 28, 38, 48, 58, 68, 79, 89, 99],
                           [[0, 100, 'active']], null_at=48)
    b = input_with_samples([0, 2, 12, 22, 32, 42, 52, 62, 72, 82, 92, 98],
                           [[0, 35, 'active'], [35, 100, 'active']])
    metric = compare(a, b, (None, None))['coverage']['heart_rate']
    assert metric['exclusions']['missing_sample_edges'] == 2
    assert metric['exclusions']['clock_gap_edges'] == 1
    assert metric['exclusions']['state_transition_edges'] == 1
    assert metric['exclusions']['utc_endpoint_mismatch_windows'] > 0
    assert not metric['performed'] and metric['median_abs_residual'] is None
