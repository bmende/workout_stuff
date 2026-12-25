import json
import socket
from datetime import UTC, datetime
from hashlib import sha256

import pytest
from _evidence_support import START, snapshot, stream
from _evidence_support import store as store
from test_match_decisions import assessment, execute
from test_match_suggestions import SECRET, coro, strava

from coaching import storage
from coaching.activity_review import review_activity
from coaching.cli import main
from coaching.config import Settings
from coaching.evidence_service import build_evidence
from coaching.match_service import MatchError
from coaching.storage import Store


def link(store, activity, *sources):
    with store.connection() as db:
        db.executemany('INSERT INTO source_links VALUES (?, ?, ?)',
                       [(source, activity, START) for source in sources])


def test_combined_review_uses_current_evidence_without_changing_canonical(store):
    source, original_id = strava(store)
    candidate = coro(store, 'confirmed')
    excluded = coro(store, 'unconfirmed')
    assessment(store, source, excluded)
    activity = execute(store, 'confirm', assessment(store, source, candidate))['activity_id']
    before = review_activity(store, activity)
    assert before['canonical']['primary_source_id'] == source
    assert before['sources'][0]['evidence']['normalized_id'] == original_id
    assert before['canonical_conflicts'] == before['complementary_conflicts'] == []

    meta = dict(id=123, sport_type='Ride', start_date=START, elapsed_time=130,
                moving_time=110, distance=630, trainer=False, name=SECRET)
    streams = dict(time=stream(list(range(131))), moving=stream([True] * 110 + [False] * 21))
    ref = snapshot(store, source, meta, meta, streams)
    pending = review_activity(store, activity)['sources'][0]
    assert pending['selected_input'] == {'strava_snapshot_id': ref}
    assert pending['status'] == 'unavailable'
    assert 'no_normalized_evidence' in pending['limitations']
    assert pending['observations']['elapsed_seconds'] is None
    version = build_evidence(store, source, strava_snapshot_id=ref)

    after = review_activity(store, activity)
    assert after['canonical'] == before['canonical']
    assert [item['source_id'] for item in after['sources']] == [source, candidate]
    observed, fit = after['sources']
    assert observed['provider'] == 'strava'
    assert observed['evidence'] == {'normalized_id': version.id,
                                    'matching_fingerprint': version.fingerprint}
    assert observed['observations']['moving_seconds'] == 110
    assert observed['observations']['timer_seconds'] is None
    assert fit['provider'] == 'coros'
    assert fit['selected_input'] == {'coros_fit_acquisition_id': candidate}
    assert fit['observations']['timer_seconds'] == 120
    assert fit['observations']['moving_seconds'] is None
    assert [c['field'] for c in after['complementary_conflicts']] == [
        'ended_at_utc', 'elapsed_seconds',
    ]
    assert after['complementary_conflicts'][1]['observations'] == [
        {'source_id': source, 'value': 130}, {'source_id': candidate, 'value': 120},
    ]
    assert after['canonical_conflicts'] == [dict(
        field='distance_m', source_id=source, canonical_value=600, source_value=630,
        canonical_provenance=before['canonical']['provenance']['distance_m'],
    )]
    assert 'time_s' not in json.dumps(after) and SECRET not in str(after)

    # A blocked current selection must not roll back to a formerly valid snapshot.
    with store.connection() as db:
        db.execute('INSERT INTO match_strava_invalidations VALUES (?, ?, ?)',
                   (source, 'streams', 1))
    blocked = review_activity(store, activity)['sources'][0]
    assert blocked['selected_input'] is None and blocked['status'] == 'unavailable'
    assert 'no_current_input' in blocked['limitations']


def test_standalone_missing_unsupported_and_malformed(store):
    activity = store.create_activity('cycling', '2024-12-31T19:00:00-05:00', 500)
    standalone = review_activity(store, activity)
    assert standalone['canonical']['origin'] == 'standalone'
    assert standalone['canonical']['primary_source_id'] is None
    assert standalone['sources'] == []
    assert standalone['canonical']['provenance']['distance_m'] == {'kind': 'standalone'}
    shifted = datetime.fromisoformat(START).astimezone(UTC).isoformat()
    projected = store.upsert_source('strava', 'summary-only', {})
    summary = store.record_acquisition(
        projected, 'summary', {'name': SECRET}, matching_inputs={
            'sport': 'Ride', 'started_at_utc': shifted, 'elapsed_seconds': 35, 'timer_seconds': 30,
        }, parser_version='synthetic', normalizer_version='synthetic',
    )
    legacy_pointer = store.upsert_source('strava', 'legacy-pointer', {})
    unsupported = store.upsert_source('unknown-synthetic', 'x', {})
    malformed = coro(store, 'malformed', malformed=True)
    with store.connection() as db:
        db.execute('UPDATE source_records SET activity_id=? WHERE id=?', (activity, legacy_pointer))
    link(store, activity, malformed, unsupported, projected)
    report = review_activity(store, activity)
    assert report['canonical_conflicts'] == []
    summary_row, unsupported_row, malformed_row = report['sources']
    assert summary_row['evidence']['summary_acquisition_id'] == summary.acquisition_id
    with store.connection() as db:
        fingerprint = db.execute(
            'SELECT matching_fingerprint FROM component_acquisitions WHERE id=?',
            (summary.acquisition_id,),
        ).fetchone()[0]
    assert summary_row['evidence']['matching_fingerprint'] == fingerprint
    assert summary_row['status'] == 'projected_summary'
    assert summary_row['observations']['projected_timer_seconds'] == 30
    assert summary_row['observations']['moving_seconds'] is None
    assert 'projected_timer_semantics_unverified' in summary_row['limitations']
    assert unsupported_row['provider'] is None
    assert unsupported_row['limitations'] == ['unsupported_provider']
    assert malformed_row['status'] == 'unavailable'
    assert malformed_row['selected_input']['unusable_normalized_id'] > 0
    assert 'normalized_evidence_unusable' in malformed_row['limitations']
    assert malformed_row['observations']['sport'] == 'unknown'
    assert SECRET not in str(report)
    with pytest.raises(MatchError, match='not found'):
        review_activity(store, activity + 1)
    with pytest.raises(MatchError, match='positive local'):
        review_activity(store, True)


def test_inactive_activity_is_not_reviewable(store):
    source, _ = strava(store)
    candidate = coro(store, 'inactive')
    activity = execute(store, 'confirm', assessment(store, source, candidate))['activity_id']
    execute(store, 'unlink', candidate)
    execute(store, 'unlink', source)
    with pytest.raises(MatchError, match='inactive'):
        review_activity(store, activity)


def test_preselection_schema_is_not_migrated(tmp_path, monkeypatch):
    store = Store(tmp_path / 'old.db')
    monkeypatch.setattr(storage, 'SCHEMA_VERSION', 12)
    store.migrate()
    activity = store.create_activity('run', START, 100)
    original = store.path.read_bytes()
    with pytest.raises(MatchError, match='requires a migrated local store'):
        review_activity(store, activity)
    assert store.path.read_bytes() == original


def test_cli_deterministic_offline_and_read_only(tmp_path, monkeypatch, capsys):
    directory = tmp_path / 'store with # characters'
    store = Store(directory / 'coaching.sqlite3')
    store.migrate()
    activity = store.create_activity('run', START, 99)
    original = sha256(store.path.read_bytes()).hexdigest()
    monkeypatch.setenv('COACHING_CONFIG_PATH', str(tmp_path / 'missing-config'))
    secrets = tmp_path / 'secrets.toml'
    secrets.write_text('not valid TOML')
    monkeypatch.setenv('COACHING_SECRETS_PATH', str(secrets))

    def unexpected(*args, **kwargs):
        pytest.fail('review attempted network, credentials, migration or writes')

    monkeypatch.setattr(socket, 'socket', unexpected)
    monkeypatch.setattr(Settings, 'initialize', unexpected)
    monkeypatch.setattr(Store, 'migrate', unexpected)
    monkeypatch.setattr(Store, 'connection', unexpected)
    args = ['--data-dir', str(directory), 'review-activity', str(activity)]
    assert main([*args, '--json']) == 0
    first = capsys.readouterr()
    assert main([*args, '--json']) == 0
    assert first == capsys.readouterr()
    assert json.loads(first.out)['canonical']['activity_id'] == activity and first.err == ''
    assert sha256(store.path.read_bytes()).hexdigest() == original
    with pytest.raises(SystemExit) as invalid:
        main([*args[:-1], 'not-a-private-ID'])
    assert invalid.value.code == 2 and 'not-a-private-ID' not in capsys.readouterr().err
    missing = tmp_path / 'missing-store'
    assert main(['--data-dir', str(missing), 'review-activity', '1']) == 1
    assert not missing.exists() and str(missing) not in capsys.readouterr().err
