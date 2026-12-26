import json
import sys
from unittest.mock import Mock

import pytest
from _evidence_support import START
from _evidence_support import store as store
from test_match_decisions import count
from test_match_suggestions import SECRET, coro, strava

from coaching import match_cli
from coaching.cli import main
from coaching.match_decisions import review
from coaching.match_service import assess
from coaching.storage import Store


@pytest.fixture
def confirmation(store):
    source, _ = strava(store, fresh=True)
    candidate = coro(store, 'match')
    subject = next(item['id'] for item in assess(store, source)['assessments']
                   if item['candidate_id'] == candidate)
    path = store.path.with_name('coaching.sqlite3')
    store.path.rename(path)
    cmd = ['--data-dir', str(path.parent), 'matches', 'confirm', str(subject),
           '--primary', str(source)]
    return Store(path), subject, source, cmd


def mock_terminals(monkeypatch, *, stdin=True, stdout=True):
    monkeypatch.setattr(sys.stdin, 'isatty', Mock(return_value=stdin))
    monkeypatch.setattr(sys.stdout, 'isatty', Mock(return_value=stdout))


@pytest.mark.parametrize(('flags', 'answer'), [([], 'y'), (['--text'], ' YES ')])
def test_interactive_confirm_applies_exact_preview(
    confirmation, monkeypatch, capsys, flags, answer,
):
    store, subject, source, cmd = confirmation
    mock_terminals(monkeypatch)
    guarded_review = Mock(wraps=review)
    monkeypatch.setattr(match_cli, 'review', guarded_review)
    preview = review(store, 'confirm', subject, option=source)

    def respond(prompt):
        output = capsys.readouterr()
        assert 'Match confirmation preview' in output.out
        assert 'Proposed action: create a new canonical activity' in output.out
        assert f'Primary source: Strava #{source}' in output.out
        assert preview['preview_token'] not in output.out
        assert not output.err
        for private in (SECRET, 'synthetic-hidden', '\x1b', 'synthetic-coro-match',
                        str(store.path.parent)):
            assert private not in output.out
        assert prompt.endswith('[y/N] ')
        assert guarded_review.call_count == 1
        assert count(store, 'match_decisions') == 0
        return answer

    monkeypatch.setattr('builtins.input', respond)
    assert main([*cmd, *flags]) == 0
    output = capsys.readouterr()
    assert 'Match confirmation: Applied' in output.out
    assert not output.err
    assert guarded_review.call_count == 2
    assert guarded_review.call_args.args[1:] == ('confirm', subject)
    assert guarded_review.call_args.kwargs == {'option': source, 'apply': preview['preview_token']}
    assert count(store, 'match_decisions') == 1
    assert count(store, 'source_links') == 2


@pytest.mark.parametrize(('answer', 'error', 'status'), [
    ('', None, 0), ('n', None, 0), ('unexpected', None, 0),
    (None, EOFError, 0), (None, KeyboardInterrupt, 130),
])
def test_interactive_confirm_cancellation_is_read_only(
    confirmation, monkeypatch, capsys, answer, error, status,
):
    store, _, _, cmd = confirmation
    mock_terminals(monkeypatch)
    respond = Mock(return_value=answer, side_effect=error)
    monkeypatch.setattr('builtins.input', respond)
    before = store.path.read_bytes()
    assert main(cmd) == status
    respond.assert_called_once()
    output = capsys.readouterr()
    assert 'Match confirmation preview' in output.out
    assert 'no changes made' in output.out.splitlines()[-1]
    assert 'unexpected' not in output.out
    assert not output.err
    assert store.path.read_bytes() == before
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0


def test_interactive_confirm_rejects_proposal_changed_during_prompt(
    confirmation, monkeypatch, capsys,
):
    store, _, source, cmd = confirmation
    activity = store.create_activity('outdoor_ride', START, 600)
    with store.connection() as db:
        db.execute('INSERT INTO source_links VALUES (?, ?, ?)', (source, activity, START))
    updated = assess(store, source)['assessments'][0]['id']
    mock_terminals(monkeypatch)

    def respond(prompt):
        assert 'Proposed action: attach to canonical activity' in capsys.readouterr().out
        with store.connection() as db:
            db.execute('UPDATE activities SET distance_m=700 WHERE id=?', (activity,))
        return 'y'

    monkeypatch.setattr('builtins.input', respond)
    assert main([*cmd[:4], str(updated)]) == 1
    output = capsys.readouterr()
    assert 'Preview is stale' in output.err
    assert 'Applied' not in output.out
    assert count(store, 'match_decisions') == 0
    assert count(store, 'source_links') == count(store, 'activities') == 1


@pytest.mark.parametrize(('stdin', 'stdout', 'flags'), [
    (False, True, []), (True, False, ['--text']), (True, True, ['--json']),
    (True, True, ['--preview']), (True, True, ['--json', '--preview']),
])
def test_confirm_preview_modes_never_prompt_or_write(
    confirmation, monkeypatch, capsys, stdin, stdout, flags,
):
    store, subject, source, cmd = confirmation
    mock_terminals(monkeypatch, stdin=stdin, stdout=stdout)
    respond = Mock(side_effect=AssertionError('preview must not ask for input'))
    monkeypatch.setattr('builtins.input', respond)
    before = store.path.read_bytes()
    assert main([*cmd, *flags]) == 0
    output = capsys.readouterr()
    if '--json' in flags:
        assert json.loads(output.out) == review(store, 'confirm', subject, option=source)
    else:
        assert 'Match confirmation preview' in output.out
        assert 'Preview token:' in output.out
    assert not output.err
    respond.assert_not_called()
    assert store.path.read_bytes() == before
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0


def test_explicit_apply_does_not_prompt_on_terminal(confirmation, monkeypatch, capsys):
    store, subject, source, cmd = confirmation
    mock_terminals(monkeypatch)
    respond = Mock(side_effect=AssertionError('explicit apply must not ask for input'))
    monkeypatch.setattr('builtins.input', respond)
    token = review(store, 'confirm', subject, option=source)['preview_token']
    assert main([*cmd, '--apply', token]) == 0
    output = capsys.readouterr()
    assert 'Match confirmation: Applied' in output.out
    assert 'preview' not in output.out
    assert not output.err
    respond.assert_not_called()
    assert count(store, 'match_decisions') == 1


def test_preview_and_apply_are_mutually_exclusive(capsys):
    with pytest.raises(SystemExit) as error:
        main(['matches', 'confirm', '1', '--preview', '--apply', 'a' * 64])
    assert error.value.code == 2
    assert 'invalid local review arguments' in capsys.readouterr().err
