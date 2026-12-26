"""Matching integration with arrivals, refreshes, and reconciliation."""

import json
from datetime import datetime, timedelta
from functools import partial

import pytest
from _evidence_support import START
from _matching_support import LABEL, REMOTE_ID, TITLE, coros, links, pair, strava
from _matching_support import local as local
from test_match_suggestions import promote_summary

from coaching import match_service, match_work
from coaching.cli import main
from coaching.locks import exclusive_lock
from coaching.match_decisions import review
from coaching.match_output import current_listing, show
from coaching.match_work import drain_matching
from coaching.match_work_schema import DIRTY
from coaching.storage import Store
from coaching.strava_commands import refresh_strava_components, sync_strava


@pytest.mark.parametrize('first', ['strava', 'coros'])
def test_manual_arrival_orders_produce_detailed_current_suggestion(local, first, capsys):
    store, client, invoke, _, _ = local
    jobs = dict(strava=lambda: strava(store, client), coros=lambda: coros(store, invoke))
    second = 'strava' if first == 'coros' else 'coros'
    assert jobs[first]()['matching']['processed'] == 1
    assert current_listing(store)['assessments'] == []
    assert jobs[second]()['matching']['assessments'] >= 1
    assert pair(store)['confidence'] == 'high'
    assert pair(store)['assessment_status'] == 'current' and not pair(store)['provisional']
    assert links(store) == 0
    item = current_listing(store, text_details=True)['assessments'][0]
    assert item['activities'] == show(store, item['id'], text_details=True)['activities']
    for provider, activity in zip(item['providers'], item['activities'], strict=True):
        assert activity['start_utc'] == START
        assert activity['end_utc'] == '2025-01-01T00:02:00+00:00'
        assert activity['end_derived'] == (provider == 'strava')
    assert main(['--data-dir', str(store.path.parent), 'matches', 'list']) == 0
    out = capsys.readouterr().out
    assert f'{TITLE[:28]}…' in out
    assert all(secret not in out for secret in (LABEL, str(REMOTE_ID), 'snapshot', 'sha256'))


def test_current_list_hides_live_links_and_unlink_restores_pair(local, capsys):
    store, client, invoke, _, calls = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    ident = original['id']
    token = review(store, 'confirm', ident)['preview_token']
    review(store, 'confirm', ident, apply=token)
    provider_calls = list(calls)
    assert current_listing(store)['assessments'] == []
    resolved = current_listing(store, include_resolved=True)['assessments'][0]
    assert resolved['eligibility'] == 'eligible'  # The saved assessment predates linking.
    assert resolved['decision']['status'] == 'already_resolved'
    assert show(store, ident)['decision']['status'] == 'already_resolved'

    base = ['--data-dir', str(store.path.parent), 'matches', 'list']
    assert main([*base, '--json']) == 0
    assert json.loads(capsys.readouterr().out)['assessments'] == []
    assert main([*base, '--include-resolved', '--json']) == 0
    assert json.loads(capsys.readouterr().out)['assessments'][0]['id'] == ident
    assert main([*base, '--history', '--json']) == 0
    history = json.loads(capsys.readouterr().out)
    assert any(item['id'] == ident for item in history['assessments'])
    assert main([*base, '--history', '--include-resolved', '--json']) == 0
    assert json.loads(capsys.readouterr().out) == history
    assert main(base) == 0
    assert not capsys.readouterr().out.lstrip().startswith('{')
    assert calls == provider_calls

    with store.connection() as db:
        primary = db.execute('SELECT primary_source_id FROM canonical_lifecycle').fetchone()[0]
    source = next(s for s in (original['source_id'], original['candidate_id']) if s != primary)
    preview = review(store, 'unlink', source)
    review(store, 'unlink', source, apply=preview['preview_token'])
    assert current_listing(store)['assessments'][0]['id'] == ident


def test_current_list_paginates_after_filtering_linked_pairs(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    source = original['source_id']
    with store.connection() as db:
        provider = db.execute('SELECT provider FROM source_records WHERE id=?',
                              (source,)).fetchone()[0]
    other = 'coros' if provider == 'strava' else 'strava'
    for index in range(4):
        peer = store.upsert_source(other, f'synthetic-page-{index}', {})
        with store.connection() as db:
            a = match_service._input(db, source, provider)
            b = match_service._input(db, peer, other)
            result = match_service.compare(a.data, b.data, [None, None])
            result.update(ambiguity='none_detected', candidate_cap_reached=False,
                          unassessed_competitors=False)
            ident = match_service._save(db, source, peer, a, b, result)
            db.execute('INSERT INTO match_current_pairs VALUES (?, ?, ?, ?, ?)',
                       (*sorted((source, peer)), ident, 0, 1))
    all_items = current_listing(store, include_resolved=True)['assessments']
    with store.connection() as db:
        activity = db.execute("INSERT INTO activities(sport_class, created_at) "
                              "VALUES ('unknown', 'test') RETURNING id").fetchone()[0]
        members = {member for item in all_items[:2]
                   for member in (item['source_id'], item['candidate_id'])}
        for member in members:
            db.execute('INSERT INTO source_links VALUES (?, ?, ?)', (member, activity, 'test'))
    expected = [item['id'] for item in all_items[2:]]
    first = current_listing(store, limit=2)
    assert [item['id'] for item in first['assessments']] == expected[:2]
    assert first['next_before'] == expected[1]
    second = current_listing(store, limit=2, before=first['next_before'])
    assert [item['id'] for item in second['assessments']] == expected[2:]
    assert second['next_before'] is None


def test_linked_pair_reassessment_refreshes_rules_without_changing_links(local, monkeypatch):
    store, client, invoke, _, calls = local
    with monkeypatch.context() as old:
        old.setattr(match_service, 'RULES_VERSION', 'local-match-v2')
        strava(store, client)
        coros(store, invoke)
        before = pair(store)
        assert before['assessment_status'] == 'current'
        assert before['eligibility'] == 'eligible' and before['confidence'] == 'high'
        ident = before['id']
        token = review(store, 'confirm', ident)['preview_token']
        review(store, 'confirm', ident, apply=token)
        assert not drain_matching(store)['more']
        linked = pair(store)
        assert linked['eligibility'] == 'already_resolved'
        assert linked['rules_version'] == 'local-match-v2'
        assert linked['assessment_status'] == 'current'

    query = 'SELECT * FROM source_links ORDER BY source_record_id'
    with store.connection() as db:
        original_links = [tuple(row) for row in db.execute(query)]
    provider_calls = list(calls)
    assert pair(store)['assessment_status'] == 'stale'
    assert not drain_matching(store)['more']
    after = pair(store)
    assert after['id'] != linked['id'] and after['rules_version'] == 'local-match-v3'
    assert after['assessment_status'] == 'current'
    assert after['confidence'] == 'high' and after['eligibility'] == 'already_resolved'
    assert after['decision']['status'] == 'already_resolved'
    assert show(store, after['id'])['plausible_count'] == 0
    with store.connection() as db:
        assert [tuple(row) for row in db.execute(query)] == original_links
    assert calls == provider_calls


def test_refresh_rejection_and_loss_of_current_head(local, monkeypatch):
    store, client, invoke, controls, _ = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    ident = original['id']
    receipt = review(store, 'reject', ident, apply=review(store, 'reject', ident)['preview_token'])
    lock = partial(exclusive_lock, store.path.parent / '.writer.lock')
    with store.connection() as db:
        source = db.execute("SELECT id FROM source_records WHERE provider='strava'").fetchone()[0]

    def refresh(kind='streams'):
        return refresh_strava_components(client, store, source_ids=[source], components=[kind],
                                         lock=lock)

    refresh()
    assert pair(store)['decision']['prior_rejection_id'] == receipt['decision_id']
    assert pair(store)['decision']['status'] == 'rejected'
    monkeypatch.setattr(match_service, 'RULES_VERSION', 'local-match-future')
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store, reconcile=True)
    assert pair(store)['decision']['status'] == 'rejected'
    controls['hr'] = 123
    refresh()
    assert pair(store)['decision']['status'] == 'reopened_evidence_changed'
    controls['stream_status'] = 404
    refresh()
    item = pair(store)
    assert item['provisional'] and item['assessment_status'] == 'current'
    assert any(e['status'] == 'no_current_input' for e in item['evidence'])
    controls['start'] = '2025-01-01T00:20:00+00:00'
    refresh('detail')
    assert pair(store)['provisional'] and links(store) == 0


def test_preexisting_reconcile_cursor_and_failed_discovery(local, monkeypatch):
    store, client, invoke, controls, _ = local
    with monkeypatch.context() as before:
        before.setattr('coaching.match_work.enabled', lambda db: False)
        strava(store, client)
        coros(store, invoke)
    with store.connection() as db:
        db.execute('DELETE FROM match_work')  # Model existing, unqueued schema-11 inputs.
    first = drain_matching(store, limit=1, reconcile=True)
    assert first['reconcile'] == {'scanned': 1, 'more': True}
    store = Store(store.path)
    second = drain_matching(store, limit=1, reconcile=True)
    assert second['reconcile'] == {'scanned': 1, 'more': False}
    assert pair(store)['confidence'] == 'high'
    with store.connection() as db:
        db.execute("UPDATE match_work SET state='processing', attempts=3 WHERE source_id=1")
        db.execute("UPDATE match_work SET state='processing', attempts=1 WHERE source_id=2")
    controls['discovery_status'] = 500
    result = sync_strava(client, store, after=1735516801, before=1735776000,
                         lock=partial(exclusive_lock, store.path.parent / '.writer.lock'))
    assert result['provider_failure'] and result['matching']['exhausted'] == 1
    assert result['matching']['processed'] == 1
    assert pair(store)['assessment_status'] == 'stale' and links(store) == 0


def test_known_pair_cursor_resumes_outside_search_window(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    first = pair(store)
    with store.connection() as db:
        ids = dict(db.execute('SELECT provider,id FROM source_records'))
        source, old_peer = ids['strava'], ids['coros']
    remote = {'labelId': 'unanchored-peer', 'sportType': 200}
    new_peer = store.upsert_source('coros', remote['labelId'], remote, sport='200')
    with store.connection() as db:
        a = match_service._input(db, source, 'strava')
        b = match_service._input(db, new_peer, 'coros')
        match_service._save(db, source, new_peer, a, b, {})
        db.execute("UPDATE match_work SET state='complete' WHERE source_id=?", (new_peer,))
        db.execute(DIRTY.format(source='?'), (source,))
    monkeypatch.setattr(match_work, 'PAIR_PAGE', 1)
    assert drain_matching(store, limit=1)['more']
    with store.connection() as db:
        row = db.execute('SELECT state,pair_cursor FROM match_work WHERE source_id=?',
                         (source,)).fetchone()
        assert tuple(row) == ('partial', old_peer)
    with monkeypatch.context() as timer:
        ticks = iter((0, 4))
        clock = type('Clock', (), {'monotonic': staticmethod(ticks.__next__)})
        timer.setattr(match_work, 'time', clock)
        report = drain_matching(Store(store.path), limit=1)
        assert report['stop'] == 'time_budget' and report['more']
    drain_matching(Store(store.path))
    items = current_listing(store)['assessments']
    assert len(items) == 2
    old = next(item for item in items if {item['source_id'], item['candidate_id']} == {
        first['source_id'], first['candidate_id'],
    })
    assert old['confidence'] == 'high' and old['assessment_status'] == 'current'
    assert next(i for i in items if i is not old)['assessment_status'] == 'withdrawn'
    assert links(store) == 0


def test_default_candidate_overflow_invalidates_original_before_drain(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    original = pair(store)
    assert original['confidence'] == 'high'
    with store.connection() as db:
        strava_id = db.execute("SELECT id FROM source_records "
                               "WHERE provider='strava'").fetchone()[0]
    start = datetime.fromisoformat(START)
    for seconds in range(301, 317):
        key = str(seconds)
        source = store.upsert_source('strava', key, {'id': seconds})
        promote_summary(store, source, 'strava', key,
                        started_at_utc=(start + timedelta(seconds=seconds)).isoformat(),
                        sport='Ride')
    for _ in range(10):
        if not drain_matching(store, limit=20)['more']:
            break
    else:
        pytest.fail('local work did not converge')
    assert current_listing(store, source=strava_id)['assessments'][0]['confidence'] == 'high'
    challenger = store.upsert_source('coros', 'challenger',
                                     {'labelId': 'challenger', 'sportType': 2}, sport='2')
    promote_summary(store, challenger, 'coros', 'challenger',
                    started_at_utc=(start + timedelta(seconds=299)).isoformat(), sport='cycling')
    assert current_listing(store, source=strava_id)['assessments'][0][
        'assessment_status'] == 'stale'
    with store.connection() as db:
        record = match_service._input(db, challenger, 'coros')
        selected, capped = match_service._pool(db, challenger, 'coros',
                                               record.data['start'], None, 16)
        assert len(selected) == 16 and capped and strava_id not in selected
    assert drain_matching(store, limit=1)['more']
    assert current_listing(store, source=strava_id)['assessments'][0][
        'assessment_status'] == 'stale'
    for _ in range(10):
        if not drain_matching(store, limit=20)['more']:
            break
    items = current_listing(store, source=strava_id)['assessments']
    assert not any(i['confidence'] == 'high' and i['assessment_status'] == 'current' for i in items)
    assert all(i['assessment_status'] != 'stale' for i in items)


def test_manual_narrow_assessment_and_third_party_links(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    third = store.upsert_source('coros', 'third', {'labelId': 'third', 'sportType': 200},
                                sport='200')
    drain_matching(store)
    item = pair(store)
    narrow, = match_service.assess(store, item['source_id'], limit=1)['assessments']
    assert narrow['id'] != item['id'] and pair(store)['id'] == item['id']
    with store.connection() as db:
        activity = db.execute("INSERT INTO activities(sport_class,created_at) VALUES ('cycling',?) "
                              'RETURNING id', (START,)).fetchone()[0]
        db.execute('INSERT INTO source_links VALUES (?,?,?)', (third, activity, START))
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store)
    assert pair(store)['assessment_status'] == 'current'
    with store.connection() as db:
        db.execute('DELETE FROM source_links WHERE source_record_id=?', (third,))
    assert pair(store)['assessment_status'] == 'stale'
    drain_matching(store)
    assert pair(store)['assessment_status'] == 'current'


def test_reconcile_preserves_work_and_generation_finishes_partial_then_retries(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    source = 1
    with store.connection() as db:
        revision = match_work.generation(db)
        db.execute("UPDATE match_work SET state='partial', pair_cursor=99, pair_through=99, "
                   'generation=? WHERE source_id=1', (revision,))
        db.execute("UPDATE match_work SET state='processing', attempts=2 WHERE source_id=2")
        match_work._seed(db, 2)
        match_work._seed(db, 2)
        assert [tuple(row) for row in db.execute(
            'SELECT state,attempts,pair_cursor FROM match_work ORDER BY source_id'
        )] == [('partial', 0, 99), ('processing', 2, 0)]
    store.upsert_source('strava', '456', {'id': 456})
    calls = []
    known = match_work._known

    def capture(db, current, cursor, through):
        calls.append((current, cursor))
        return known(db, current, cursor, through)

    monkeypatch.setattr(match_work, '_known', capture)
    for _ in range(5):
        if not drain_matching(Store(store.path))['more']:
            break
    cursors = [cursor for ident, cursor in calls if ident == source]
    assert cursors[:2] == [99, 0]
    assert any(i['assessment_status'] == 'current' for i in current_listing(store)['assessments'])


def test_refresh_and_pending_both_advance_under_eight_arrivals_per_run(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    target = {pair(store)['source_id'], pair(store)['candidate_id']}
    with store.connection() as db:
        original = match_work.generation(db)
    for batch in range(5):
        for i in range(8):
            key = str(100 + 8 * batch + i)
            store.upsert_source('strava', key, {'id': int(key)})
        report = drain_matching(Store(store.path))
        assert report['admitted'] == 8 and 2 <= report['refresh_admitted'] <= 4
        assert report['more']
        with store.connection() as db:
            rows = db.execute('SELECT source_id,generation FROM match_work').fetchall()
            assert all(row[1] > original for row in rows if row[0] in target)
            assert sum(row[1] > 0 for row in rows if row[0] not in target) >= 4 * (batch + 1)


def test_later_known_pages_run_during_unrelated_revisions(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    peers = []
    for i in range(3):
        label = f'fixture-peer-{i}'
        peers.append(store.upsert_source('coros', label, {'labelId': label, 'sportType': 200},
                                         sport='200'))
    with store.connection() as db:
        for peer in peers:
            match_service._save(db, 1, peer, match_service._input(db, 1, 'strava'),
                                match_service._input(db, peer, 'coros'), {})
        db.execute(DIRTY.format(source='?'), (1,))
    monkeypatch.setattr(match_work, 'PAIR_PAGE', 1)
    cursors = []
    known = match_work._known

    def capture(db, source, cursor, through):
        if source == 1:
            cursors.append(cursor)
        return known(db, source, cursor, through)

    monkeypatch.setattr(match_work, '_known', capture)
    for tick in range(32):
        key = str(800 + tick)
        store.upsert_source('strava', key, {'id': int(key)})
        drain_matching(Store(store.path), limit=1)
        if len(cursors) == 4:
            break
    assert cursors == [0, 2, *peers[:2]]
    with store.connection() as db:
        row = db.execute('SELECT state,generation FROM match_work WHERE source_id=1').fetchone()
        assert row['state'] == 'complete' and row['generation'] < match_work.generation(db)


def test_reconcile_unchanged_unverified_fit_does_not_churn_pool(local, monkeypatch):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    with store.connection() as db:
        path = db.execute('SELECT relative_path FROM original_files').fetchone()[0]
        start = match_work.generation(db)
    (store.path.parent / path).unlink()
    assert drain_matching(store, reconcile=True)['evidence']['unverified_fit'] >= 1
    with store.connection() as db:
        revision = match_work.generation(db)
        assert revision == start + 1
    normalize = match_work._normalize

    def observe(db, namespace, source, provider):
        if provider == 'coros':
            assert match_service._input(db, source, provider).normalized is None
        return normalize(db, namespace, source, provider)

    monkeypatch.setattr(match_work, '_normalize', observe)
    for _ in range(5):
        assert drain_matching(store, reconcile=True)['evidence']['unverified_fit'] == 1
        with store.connection() as db:
            assert match_work.generation(db) == revision


def test_legacy_marker_store_writes_invalidate_third_party_pair(local):
    store, client, invoke, _, _ = local
    strava(store, client)
    coros(store, invoke)
    main_pair = {pair(store)['source_id'], pair(store)['candidate_id']}
    # Keep the marker's source distinct from both endpoints of the published pair.
    third = store.upsert_source('coros', 'third-marker',
                                {'labelId': 'third-marker', 'sportType': 2}, sport='2')
    promote_summary(store, third, 'coros', 'third-marker', started_at_utc=START, sport='cycling')
    drain_matching(store)

    def original():
        return next(i for i in current_listing(store)['assessments']
                    if {i['source_id'], i['candidate_id']} == main_pair)

    assert original()['assessment_status'] == 'current'
    key = 'coros:fit:third-marker:200'
    for value in ({'status': 'downloaded'}, {'status': 'fixture-update'}):
        store.set_state(key, value)
        assert original()['assessment_status'] == 'stale'
        drain_matching(store)
        assert original()['assessment_status'] == 'current'
    with store.connection() as db:
        revision = match_work.generation(db)
        db.execute('DELETE FROM state WHERE key=?', (key,))
        assert match_work.generation(db) == revision + 1
    assert original()['assessment_status'] == 'stale'
