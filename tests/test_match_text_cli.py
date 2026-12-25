import json
import socket

import pytest
from _evidence_support import START
from _evidence_support import store as store
from test_match_suggestions import SECRET, coro, strava

from coaching.cli import main
from coaching.match_output import listing, show
from coaching.match_service import assess
from coaching.storage import Store


@pytest.mark.parametrize('command', [
    ['matches', 'list'], ['matches', 'show', '1'],
    ['matches', 'confirm', '1'], ['review-activity', '1'],
])
def test_output_flags_are_mutually_exclusive(command, capsys):
    with pytest.raises(SystemExit) as error:
        main([*command, '--text', '--json'])
    assert error.value.code == 2
    assert capsys.readouterr().err


def test_numeric_display_preserves_exact_preview_values():
    from coaching.review_text import _number

    assert _number(123.4567, 'm') == '123.4567 m'
    assert _number(0.00001, 'm') == '1e-05 m'
    assert _number(600.0, 'm') == '600 m'
    assert _number(0.00001, signed=True) == '+1e-05'


def test_match_list_table_activity_values():
    from zoneinfo import ZoneInfo

    from coaching.review_text import match_list_text

    match = {
        'id': 7, 'source_id': 1, 'candidate_id': 2, 'providers': ['strava', 'coros'],
        'confidence': 'high', 'provisional': False, 'decision': {'status': 'undecided'},
        'activities': [
            {'title': 'Synthetic morning run', 'start_utc': '2025-01-01T12:00:00+00:00',
             'end_utc': '2025-01-01T13:00:00+00:00', 'end_derived': True},
            {'title': None, 'start_utc': None, 'end_utc': None},
        ],
    }
    text = match_list_text({'assessments': [match]}, timezone=ZoneInfo('America/New_York'))
    lines = text.splitlines()
    header = next(line for line in lines if line.startswith('Match ID'))
    start = lines.index(header) + 2
    source, candidate = lines[start:start + 2]
    assert 'Synthetic morning run' in source
    assert '2025-01-01 07:00:00-05:00' in source
    assert '2025-01-01 08:00:00-05:00 (derived)' in source
    assert candidate.count('Unavailable') == 3
    assert 'America/New_York' in text
    assert lines[start + 2] == ''


def test_match_text_tables_are_offline_deterministic_and_read_only(store, capsys, monkeypatch):
    source, _ = strava(store, fresh=True)
    agreement = coro(store, 'match')
    conflict = coro(store, 'conflict', different=True)
    sparse = store.upsert_source('coros', 'synthetic-sparse', {}, sport='2', started_at_utc=START)
    ids = {item['candidate_id']: item['id'] for item in assess(store, source)['assessments']}
    path = store.path.with_name('coaching.sqlite3')
    store.path.rename(path)
    store = Store(path)
    monkeypatch.setenv('COACHING_CONFIG_PATH', str(path.parent / 'missing-config'))
    before = path.read_bytes()

    def forbidden(*args, **kwargs):
        pytest.fail('local review attempted network access')

    monkeypatch.setattr(socket, 'socket', forbidden)
    base = ['--data-dir', str(store.path.parent), 'matches']

    def run(*args):
        assert main([*base, *args]) == 0
        out = capsys.readouterr()
        assert not out.err
        assert all(private not in out.out for private in (
            SECRET, 'synthetic-coro-', 'synthetic-sparse', str(store.path.parent), '\x1b',
        ))
        return out.out

    args = ('list', '--history', '--source', str(source), '--limit', '2')
    original = run(*args, '--json')
    assert json.loads(original) == listing(store, source=source, limit=2)
    listed = run(*args, '--text')
    assert 'Match assessment history' in listed and 'Next page' in listed
    for label in ('Match ID', 'Confidence', 'Decision', 'Role', 'Local source',
                  'Activity name', 'Start', 'End', 'Start diff.', 'Elapsed diff.',
                  'Distance diff.', 'Conflicts'):
        assert label in listed
    lines = listed.splitlines()
    header = next(line for line in lines if line.startswith('Match ID'))
    positions = [header.index(label) for label in (
        'Match ID', 'Confidence', 'Decision', 'Role', 'Local source', 'Activity name',
        'Start', 'End', 'Start diff.', 'Elapsed diff.', 'Distance diff.', 'Conflicts',
    )]
    table_start = lines.index(header) + 2
    rows = lines[table_start:table_start + 4]
    assert len(rows) == 4
    for first, second in zip(rows[::2], rows[1::2], strict=True):
        assert first[positions[0]:positions[1]].strip().startswith('#')
        assert first[positions[1]:positions[2]].strip()
        assert first[positions[2]:positions[3]].strip()
        assert first[positions[3]:positions[4]].strip() == 'Source'
        assert second[positions[3]:positions[4]].strip() == 'Candidate'
        assert {first[positions[4]:positions[5]].split()[0],
                second[positions[4]:positions[5]].split()[0]} == {'Strava', 'COROS'}
        assert all(row[positions[5]:positions[6]].strip() for row in (first, second))
    assert listed == run(*args, '--text')
    assert listed == run(*args)
    assert original == run(*args, '--json')
    assert 'Current match assessments' in run('list', '--text')
    assert 'No match assessments found' in run('list', '--source', '99999', '--text')

    original = run('show', str(ids[conflict]), '--json')
    assert json.loads(original) == show(store, ids[conflict])
    contradicted = run('show', str(ids[conflict]), '--text')
    assert 'Heart rate disagrees in compared samples' in contradicted
    assert 'Hard contradictions' in contradicted and 'conflicting_heart_rate' not in contradicted
    assert contradicted == run('show', str(ids[conflict]))
    assert original == run('show', str(ids[conflict]), '--json')
    missing = run('show', str(ids[sparse]), '--text')
    assert 'Provisional: Yes' in missing
    assert 'Elapsed time missing on one or both sides' in missing
    assert 'Hard contradictions:\n  - None reported' in missing
    assert 'Unavailable' in missing

    args = ('confirm', str(ids[agreement]), '--primary', str(source))
    original = run(*args, '--json')
    preview = run(*args, '--text')
    token = json.loads(original)['preview_token']
    assert token == preview.split('Preview token: ')[1].splitlines()[0]
    assert preview == run(*args, '--text') == run(*args)
    assert original == run(*args, '--json')
    assert 'preview — no changes made' in preview and 'create a new canonical activity' in preview
    assert f'Primary source: Strava #{source}' in preview
    assert '--apply PREVIEW_TOKEN' in preview and '600 m' in preview
    assert store.path.read_bytes() == before

    # Deliberate application accepts the same token in either output mode.
    assert 'Match confirmation: Applied' in run(*args, '--apply', token, '--text')
    receipt = json.loads(run(*args, '--apply', token, '--json'))
    assert receipt['replayed'] is True

    extra = coro(store, 'extra')
    attach = next(item['id'] for item in assess(store, source)['assessments']
                  if item['candidate_id'] == extra)
    before = path.read_bytes()
    preview = run('confirm', str(attach), '--text')
    assert f"attach to canonical activity #{receipt['activity_id']}" in preview
    assert 'Existing primary and saved values stay unchanged' in preview
    assert f'Primary source: Strava #{source}' in preview
    assert 'Currently linked:' in preview
    assert path.read_bytes() == before
