import json

import pytest
from test_match_suggestions import coro, strava

from coaching import auto_link
from coaching.cli import main
from coaching.match_decisions import MatchError, review, undo_auto
from coaching.match_work import drain_matching
from coaching.storage import Store


def _decision_count(store):
    with store.read_connection() as db:
        return db.execute('SELECT count(*) FROM match_decisions').fetchone()[0]


def test_auto_link_dry_run_policy(tmp_path, monkeypatch, capsys):
    store = Store(tmp_path / 'coaching.sqlite3')
    command = ['--data-dir', str(tmp_path), 'matches', 'auto-link']
    assert main([*command, '--dry-run', '--json']) == 1
    assert 'coaching init' in capsys.readouterr().err
    assert not store.path.exists()
    store.migrate()
    strava(store)
    coro(store, 'auto-candidate')
    assert auto_link.inspect(store) == {'enabled': False, 'policy_version': 'auto-link-v1'}
    dirty = auto_link.inspect(store, dry_run=True)
    assert dirty['stop'] == 'matching_not_ready'
    assert dirty['readiness']['pending_work'] == 2
    # Preserve the deliberately injected verified normalized fixtures without rebuilding FITs.
    with store.connection() as db:
        db.execute('''UPDATE match_work SET evidence_state='detailed', marker_revision=0
                      WHERE source_id IN (SELECT id FROM source_records WHERE provider='coros')''')
    assert not drain_matching(store, limit=20)['more']
    with monkeypatch.context() as guard:
        def no_write(*args, **kwargs):
            pytest.fail('a read-only command attempted a writable connection')

        guard.setattr(Store, 'connection', no_write)
        assert main([*command, '--dry-run', '--json']) == 0
        preview = json.loads(capsys.readouterr().out)
    assert preview['mode'] == 'snapshot_only'
    assert not preview['enabled']
    assert len(preview['would_link']) == 1, preview
    assert _decision_count(store) == 0


def test_auto_link_enable_applies_offline(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    strava(store)
    coro(store, 'auto-candidate')
    with store.connection() as db:
        db.execute('''UPDATE match_work SET evidence_state='detailed', marker_revision=0
                      WHERE source_id IN (SELECT id FROM source_records WHERE provider='coros')''')
    first = auto_link.set_enabled(store, True)
    assert first['enabled']
    assert len(first['applied']) == 1, first
    assert _decision_count(store) == 1
    assert not auto_link.set_enabled(store, True)['applied']
    assert not auto_link.set_enabled(store, False)['enabled']
    assert _decision_count(store) == 1


def test_auto_link_reconciliation_resumes_without_restarting(tmp_path, monkeypatch):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    for number in range(4):
        store.upsert_source('coros', f'fabricated-{number}', {})
    with store.connection() as db:
        db.execute('DELETE FROM match_work')
    monkeypatch.setattr(auto_link, 'MAX_ADMISSIONS', 2)
    first = auto_link.set_enabled(store, True)
    assert first['reconciled_rows'] == 2
    assert first['matching_admissions'] == 0
    assert first['stop'] == 'admission_budget'
    second = auto_link.set_enabled(store, True)
    assert second['reconciled_rows'] == 2
    assert second['matching_admissions'] == 0
    third = auto_link.set_enabled(store, True)
    assert third['reconciled_rows'] == 0
    assert third['matching_admissions'] == 2
    with store.read_connection() as db:
        progress = db.execute('SELECT * FROM auto_link_settings').fetchone()
        assert progress['reconcile_complete_through'] == 4
        assert progress['reconcile_after'] == 0
        assert progress['reconcile_through'] is None


def test_auto_link_undo_suppression(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    strava(store)
    coro(store, 'auto-candidate')
    with store.connection() as db:
        db.execute('''UPDATE match_work SET evidence_state='detailed', marker_revision=0
                      WHERE source_id IN (SELECT id FROM source_records WHERE provider='coros')''')
    receipt, = auto_link.set_enabled(store, True)['applied']
    decision = receipt['decision_id']
    preview = undo_auto(store, decision)
    with pytest.raises(MatchError, match='stale'):
        undo_auto(store, decision, apply='0' * 64)
    with store.connection() as db:
        db.execute('''CREATE TRIGGER undo_test_failure BEFORE INSERT ON auto_link_undos BEGIN
                      SELECT RAISE(ABORT, 'synthetic failure'); END''')
    from coaching.live_fit import LiveFitError

    with pytest.raises(LiveFitError):
        undo_auto(store, decision, apply=preview['preview_token'])
    assert _decision_count(store) == 1
    with store.connection() as db:
        assert db.execute('SELECT count(*) FROM source_links').fetchone()[0] == 2
        db.execute('DROP TRIGGER undo_test_failure')
        token, = db.execute('SELECT preview_token FROM match_decisions WHERE id=?',
                            (decision,)).fetchone()
    assert undo_auto(store, decision, apply=preview['preview_token'])['status'] == 'undone'
    assert undo_auto(store, decision, apply=preview['preview_token'])['replayed']
    assert _decision_count(store) == 3
    with pytest.raises(MatchError, match='original associations'):
        review(store, 'confirm', receipt['assessment_id'], apply=token)
    resumed = auto_link.set_enabled(Store(store.path), True)
    assert resumed['held'] == {'undo_suppression': 1}
    preview = review(store, 'confirm', receipt['assessment_id'])
    assert review(store, 'confirm', receipt['assessment_id'],
                  apply=preview['preview_token'])['decision_id'] > decision


def test_auto_link_unknown_competitor_holds_even_with_complete_work(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    strava(store)
    fit_source = coro(store, 'auto-candidate')
    store.upsert_source('coros', 'fabricated-history', {}, sport='2')
    with store.connection() as db:
        db.execute('UPDATE match_work SET evidence_state=\'detailed\', marker_revision=0 '
                   'WHERE source_id=?', (fit_source,))
    assert not drain_matching(store, limit=20)['more']
    report = auto_link.inspect(store, dry_run=True)
    assert report['readiness'] == {}
    assert report['held'] == {'unplaceable_competitor': 1}
    assert not auto_link.set_enabled(store, True)['applied']
    assert _decision_count(store) == 0
