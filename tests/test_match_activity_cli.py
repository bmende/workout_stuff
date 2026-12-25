import json

import pytest
from _evidence_support import START
from _evidence_support import store as store

from coaching.cli import main
from coaching.match_decisions import review
from coaching.match_output import listing, show
from coaching.match_service import assess
from coaching.storage import Store


def test_match_tables_show_assessment_times_across_dst(store, capsys, monkeypatch):
    start = '2025-11-02T05:59:30+00:00'
    end = '2025-11-02T06:01:30+00:00'
    strava_id = store.upsert_source(
        'strava', '738261', {'id': 738261, 'name': 'Fall ride', 'other': '/private/data'},
        sport='Ride', started_at_utc=start, elapsed_seconds=120, ended_at_utc=end,
        distance_m=600, provenance={'ended_at_utc': 'derived_from_start_date_plus_elapsed_time'},
    )
    coros_id = store.upsert_source('coros', 'synthetic', {}, sport='cycling',
                                  started_at_utc=start, elapsed_seconds=120, distance_m=600)
    aid = assess(store, strava_id)['assessments'][0]['id']
    path = store.path.with_name('coaching.sqlite3')
    store.path.rename(path)
    store = Store(path)
    monkeypatch.setenv('COACHING_CONFIG_PATH', str(path.parent / 'missing-config'))
    monkeypatch.delenv('COACHING_TIMEZONE', raising=False)

    def run(*args):
        assert main(['--data-dir', str(path.parent), 'matches', *args]) == 0
        result = capsys.readouterr()
        assert not result.err
        return result.out

    def tables():
        return (run('list', '--history'), run('show', str(aid)))

    listed, details = tables()
    for text in (listed, details):
        assert 'America/New_York' in text
        assert text.count('2025-11-02 01:59:30-04:00') == 2
        assert text.count('2025-11-02 01:01:30-05:00 (derived)') == 1
        assert 'Fall ride' in text
        assert 'Unavailable' in text
        assert '/private/data' not in text and '738261' not in text
    assert '120 s' in details and '600 m' in details and 'Cycling' in details
    lines = listed.splitlines()
    header = next(line for line in lines if line.startswith('Match ID'))
    candidate = lines[lines.index(header) + 3]
    assert candidate[header.index('End'):header.index('Start diff.')].strip() == 'Unavailable'

    monkeypatch.setenv('COACHING_TIMEZONE', 'UTC')
    for text in tables():
        assert 'UTC (UTC offsets shown)' in text
        assert '2025-11-02 05:59:30+00:00' in text
        assert '2025-11-02 06:01:30+00:00 (derived)' in text
    # New selected evidence must not replace the data cited by the saved assessment.
    store.upsert_source('coros', 'synthetic', {}, sport='cycling',
                        started_at_utc=end, elapsed_seconds=120, ended_at_utc=end, distance_m=700)
    item = show(store, aid, text_details=True)
    assert item['candidate_id'] == coros_id
    assert item['decision']['status'] == 'reassessment_required'
    assert item['activities'] == listing(store, text_details=True)['assessments'][0]['activities']
    assert item['activities'][1]['start_utc'] == start
    assert item['activities'][1]['end_utc'] is None
    assert item['activities'][1]['distance_m'] == 600
    assert 'activities' not in json.loads(run('show', str(aid), '--json'))
    assert 'activities' not in json.loads(run('list', '--history', '--json'))['assessments'][0]


@pytest.mark.parametrize(('name', 'provider_id', 'shown'), [
    ('Early\n\t ride', 123, 'Early ride'),
    ('東' * 200, 123, '東' * 14 + '…'),
    ('Before\x1b[31mAfter', 123, None),
    ('Before\x9b31mAfter', 123, None),
    ('Before\u202eAfter', 123, None),
    ('Before\ud800After', 123, None),
    ('/private/filename', 123, None),
    ('Unverified title', 124, None),
])
def test_current_title_is_bounded_safe_and_independent_of_matching(store, name, provider_id, shown):
    metrics = dict(sport='Ride', started_at_utc=START, elapsed_seconds=120, distance_m=600)
    source = store.upsert_source('strava', '123', {'id': 123, 'name': 'Original'}, **metrics)
    store.upsert_source('coros', 'synthetic', {}, **{**metrics, 'sport': 'cycling'})
    assessment = assess(store, source)['assessments'][0]
    aid = assessment['id']
    before = show(store, aid)
    token = review(store, 'confirm', aid)['preview_token']
    store.upsert_source('strava', '123', {'id': provider_id, 'name': name}, **metrics)

    after = show(store, assess(store, source)['assessments'][0]['id'])
    # A new summary has a different acquisition ID even when its measurements match.
    assert {k: v for k, v in after.items() if k not in ('id', 'source_summary_id')} == {
        k: v for k, v in before.items() if k not in ('id', 'source_summary_id')
    }
    assert show(store, aid) == before
    assert review(store, 'confirm', aid, text_details=True)['preview_token'] == token
    activities = show(store, aid, text_details=True)['activities']
    assert activities == listing(store, text_details=True)['assessments'][0]['activities']
    assert activities[0]['title'] == shown
