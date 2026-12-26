import json
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from test_match_suggestions import coro, strava

from coaching.cli import main
from coaching.match_decisions import review
from coaching.match_service import MatchError
from coaching.match_work import drain_matching
from coaching.storage import Store
from coaching.weekly_review import calendar, review_week


@pytest.mark.parametrize(('day', 'hours'), [('2025-03-03', 167), ('2025-10-27', 169)])
def test_review_week_calendar_boundaries(day, hours):
    tz = ZoneInfo('America/New_York')
    now = datetime(2025, 12, 31, tzinfo=UTC)
    _, (_, start), end, partial = calendar(day, tz, now=now)
    assert end - start == timedelta(hours=hours)
    assert not partial
    assert calendar(None, tz, now=now)[1][0].isoformat() == '2025-12-22'
    assert calendar('2025-12-29', tz, now=now)[3]
    for invalid in ('2026-01-05', '2025-12-28', '2025-W52-1'):
        with pytest.raises(MatchError):
            calendar(invalid, tz, now=now)


def test_review_week_canonical_totals_and_coverage(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    first = store.create_activity('run', '2025-01-06T05:00:00Z', 0)
    second = store.create_activity('run', '2025-01-06T06:00:00+01:00', None)
    store.create_activity('run', '2025-01-13T05:00:00Z', 100)
    store.create_activity('outdoor_ride', '2025-01-06T04:59:59Z', 100)
    store.create_activity('unknown', None, 0)
    result = review_week(store, ZoneInfo('America/New_York'), week='2025-01-06')
    assert [row['activity_id'] for row in result['current']['workouts']] == [first, second]
    assert result['current']['canonical']['total']['distance_m'] == dict(
        known_sum=0, contributing=1, missing=1)
    assert result['comparison']['deltas']['total']['distance_m']['value'] is None
    assert result['previous']['canonical']['total']['workouts'] == 1
    assert result['unplaced']['canonical'] == 1


def test_review_week_cli_read_only_walkthrough(tmp_path, monkeypatch, capsys):
    command = ['--data-dir', str(tmp_path), 'review-week', '--week', '2024-12-30']
    store = Store(tmp_path / 'coaching.sqlite3')
    assert main(command) == 1
    assert 'coaching init' in capsys.readouterr().err
    assert not store.path.exists()
    store.migrate()
    activity = store.create_activity('run', '2025-01-01T12:00:00Z', 5600)
    source, _ = strava(store)
    with monkeypatch.context() as guard:
        def fail(*args, **kwargs):
            pytest.fail('weekly report attempted a store write')

        guard.setattr(Store, 'connection', fail)
        guard.setattr(Store, 'migrate', fail)
        assert main(command) == 0
        text = capsys.readouterr().out
        assert '5.60 km' in text and 'no confirmed primary' in text
        assert f'strava source {source}' in text and 'counted' in text
        assert main([*command, '--json']) == 0
        data = json.loads(capsys.readouterr().out)
        assert data['current']['workouts'][0]['activity_id'] == activity
        assert data['current']['single_provider']['total']['workouts'] == 1
    assert main(['--data-dir', str(tmp_path), 'review-activity', str(activity), '--json']) == 0


def test_review_week_single_provider_then_counterpart(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    source, _ = strava(store)

    def report():
        return review_week(store, UTC, week='2024-12-30')

    assert report()['current']['single_provider']['total']['workouts'] == 1
    other = coro(store, 'weekly')
    with store.connection() as db:
        db.execute("UPDATE match_work SET evidence_state='detailed', marker_revision=0 "
                   'WHERE source_id=?', (other,))
    assert not drain_matching(store, limit=20)['more']
    paired = report()
    assert paired['confirmable_pairs']['count'] == 1, paired
    assert {row['status'] for row in paired['current']['unlinked']} == {'possible_match'}
    with store.read_connection() as db:
        subject, = db.execute('SELECT assessment_id FROM match_current_pairs WHERE pair_low=?',
                              (source,)).fetchone()
    preview = review(store, 'confirm', subject)
    review(store, 'confirm', subject, apply=preview['preview_token'])
    confirmed = report()['current']
    assert confirmed['combined_counted']['total']['workouts'] == 1
    assert confirmed['combined_counted']['complete']
    assert confirmed['canonical']['total']['elapsed_seconds']['known_sum'] == 120


def test_review_week_single_provider_search_bounds(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    strava(store)
    store.upsert_source('coros', 'fabricated-history', {}, sport='2')
    assert not drain_matching(store, limit=20)['more']
    result = review_week(store, UTC, week='2024-12-30')
    week = result['current']
    assert week['unlinked'][0]['reason'] == 'unplaceable_competitor'
    assert not week['combined_counted']['complete']
    assert week['single_provider']['total']['workouts'] is None
    assert result['unplaced']['unlinked'] == 1
