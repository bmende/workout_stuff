import json
import socket
from hashlib import sha256

import pytest
from test_coros_fit_delivery import live as delivery_fixture
from test_fit_recovery import interrupt
from test_match_suggestions import strava

from coaching.cli import main
from coaching.locks import exclusive_lock
from coaching.match_decisions import review
from coaching.match_service import assess
from coaching.recovery import MANIFEST
from coaching.storage import Store
from coaching.sync import Scheduler


def _run(directory, *args):
    return main(['--data-dir', str(directory), *map(str, args)])


def _dump(store, table):
    with store.read_connection() as db:
        return list(map(tuple, db.execute(f'SELECT * FROM {table} ORDER BY 1')))


def _archive_bytes(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob('*') if p.is_file()}


@pytest.mark.parametrize('checkpoint', ['after_intent_commit', 'after_promotion'])
def test_backup_restore_rehearsal(tmp_path, monkeypatch, capsys, checkpoint):
    original = tmp_path / 'original'
    original.mkdir(mode=0o700)
    commands, calls, fit = delivery_fixture.__wrapped__(original)
    (original / 'raw/coros-mcp-tools.json').chmod(0o600)
    interrupt(monkeypatch, commands, checkpoint)
    store = commands.store
    source, _ = strava(store)
    # Summary-only COROS record, so every retained reference in the fixture is real.
    match_source = store.upsert_source('coros', 'fabricated-pair', {}, sport='cycling',
                                       started_at_utc='2025-01-01T00:00:00Z', distance_m=600)
    result = assess(store, source)
    subject = next(row['id'] for row in result['assessments']
                   if row['candidate_id'] == match_source)
    preview = review(store, 'confirm', subject)
    activity = review(store, 'confirm', subject, apply=preview['preview_token'])['activity_id']
    Scheduler(store, original / '.writer.lock').set_enabled('strava', True)
    with store.connection() as db:
        db.execute('UPDATE auto_link_settings SET enabled=1')
    calls_before = tuple(calls)
    decisions = _dump(store, 'match_decisions')
    intents = _dump(store, 'live_fit_intents')
    assert intents and not _dump(store, 'live_fit_intent_completions')
    archive, clone = tmp_path / 'archive', tmp_path / 'clone'

    def tripwire(*args, **kwargs):
        pytest.fail('network, provider or credential access in offline rehearsal')

    import coaching.config as config

    monkeypatch.setattr(socket.socket, 'connect', tripwire)
    monkeypatch.setattr(socket.socket, 'connect_ex', tripwire)
    monkeypatch.setenv('COACHING_SECRETS_PATH', str(original / 'raw'))
    monkeypatch.setenv('STRAVA_CLIENT_SECRET', 'fabricated-hostile-inherited-value')
    monkeypatch.setenv('COROS_MCP_URL', 'https://example.invalid/')
    # No configuration is needed for the explicit backup path or for restore.
    with monkeypatch.context() as guard:
        guard.setattr(config.Settings, 'from_environment', tripwire)
        assert _run(original, 'backup-local', archive) == 0
        sealed = _archive_bytes(archive)
        assert _run(original, 'restore-local', archive, clone) == 0
    capsys.readouterr()
    assert _run(clone, 'sync', 'run-due') == 1
    assert 'Offline restore' in capsys.readouterr().err
    assert _run(clone, 'coros', 'refresh', 1) == 1
    assert 'Offline restore' in capsys.readouterr().err
    assert _run(clone, 'matches', 'auto-link', '--enable') == 1
    assert 'offline restore' in capsys.readouterr().err
    restored = Store(clone / store.path.name)
    assert _dump(restored, 'match_decisions') == decisions
    assert _dump(restored, 'live_fit_intents') == intents
    assert not (clone / 'tokens').exists()
    assert not Scheduler(restored, clone / '.writer.lock').status()['strava']['enabled']
    assert _dump(restored, 'auto_link_settings')[0][1] == 0
    assert Scheduler(store, original / '.writer.lock').status()['strava']['enabled']
    assert _dump(store, 'auto_link_settings')[0][1] == 1
    assert Scheduler(restored, clone / '.writer.lock').run_due({'strava': tripwire}) == {}
    assert tuple(calls) == calls_before
    assert _archive_bytes(archive) == sealed
    digest = sha256(fit).hexdigest()
    fit_path = clone / 'raw' / f'{digest}.fit'
    if checkpoint == 'after_promotion':
        assert sha256(fit_path.read_bytes()).hexdigest() == digest
    else:
        assert not fit_path.exists()
    for selected in ('review-activity', 'review-week'):
        options = [activity] if selected == 'review-activity' else ['--week', '2024-12-30']
        assert _run(original, selected, *options, '--json') == 0
        expected = json.loads(capsys.readouterr().out)
        assert _run(clone, selected, *options, '--json') == 0
        assert json.loads(capsys.readouterr().out) == expected
    for path in [archive, clone, *archive.rglob('*'), *clone.rglob('*')]:
        assert path.stat().st_mode & 0o077 == 0

    # A self-consistent manifest is not enough if a database reference was removed.
    response = next(archive.glob('raw/coros-mcp/*.json'))
    manifest = json.loads((archive / MANIFEST).read_text())
    response.unlink()
    del manifest['files'][response.relative_to(archive).as_posix()]
    (archive / MANIFEST).write_text(json.dumps(manifest))
    rejected = tmp_path / 'no-response'
    assert _run(original, 'restore-local', archive, rejected) == 1
    assert not rejected.exists()
    assert 'database file reference' in capsys.readouterr().err


def test_backup_restore_rejects_unsafe_or_incomplete_data(tmp_path, capsys):
    original = tmp_path / 'original'
    original.mkdir(mode=0o700)
    store = Store(original / 'coaching.sqlite3')
    store.migrate()
    archive = tmp_path / 'archive'
    with exclusive_lock(original / '.writer.lock'):
        assert _run(original, 'backup-local', archive) == 1
    assert 'writer lock unavailable' in capsys.readouterr().err
    assert not archive.exists()
    raw = original / 'raw'
    raw.mkdir(mode=0o700)
    (raw / 'unsafe').symlink_to(store.path)
    assert _run(original, 'backup-local', archive) == 1
    assert not archive.exists()
    (raw / 'unsafe').unlink()
    assert _run(original, 'backup-local', archive) == 0
    assert _run(original, 'restore-local', archive, original) == 1
    original_manifest = (archive / MANIFEST).read_text()
    tampered = json.loads(original_manifest)
    tampered['files']['raw/../coaching.sqlite3'] = tampered['files']['coaching.sqlite3']
    (archive / MANIFEST).write_text(json.dumps(tampered))
    clone = tmp_path / 'clone'
    assert _run(original, 'restore-local', archive, clone) == 1
    assert not clone.exists()
    (archive / MANIFEST).write_text(original_manifest)
    with (archive / 'coaching.sqlite3').open('ab') as handle:
        handle.write(b'fabricated tamper')
    assert _run(original, 'restore-local', archive, clone) == 1
    assert not clone.exists()
