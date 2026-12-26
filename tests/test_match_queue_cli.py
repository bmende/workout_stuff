"""Exercise terminal review against synthetic evidence and real guarded writes."""

from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest
from _evidence_support import START
from test_match_confirm_cli import mock_terminals
from test_match_decisions import count

from coaching import match_queue, match_queue_cli
from coaching.cli import main
from coaching.locks import exclusive_lock
from coaching.match_decisions import review
from coaching.match_output import current_listing
from coaching.match_service import _assess
from coaching.match_work import drain_matching
from coaching.match_work_schema import generation
from coaching.storage import Store


@pytest.fixture
def terminal(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    return store, ['--data-dir', str(tmp_path), 'matches', 'confirm']


def shifted(days):
    return (datetime.fromisoformat(START) + timedelta(days=days)).isoformat()


def source(store, provider, number, start, *, distance=600):
    external = str(9000000 + number) if provider == 'strava' else f'synthetic-label-{number}'
    payload = (dict(id=int(external), name='synthetic\x1b[31m unsafe') if provider == 'strava'
               else dict(labelId=external, sportType=2))
    return store.upsert_source(provider, external, payload,
                               sport='Ride' if provider == 'strava' else '2',
                               started_at_utc=start, elapsed_seconds=120, distance_m=distance)


def drain(store):
    report = drain_matching(store)
    assert not report['more'] and not report['errors']


def publish(store, local, candidate, *, limit=16, known=(), refresh=True):
    if refresh:
        drain(store)
    with store.connection() as db:
        result = _assess(db, local, limit=limit, known=known, publish_generation=generation(db))
    return next(item['id'] for item in result['assessments'] if item['candidate_id'] == candidate)


def pair(store, number, day, *, distance=600):
    start = shifted(day)
    a = source(store, 'strava', number, start)
    b = source(store, 'coros', number, start, distance=distance)
    return a, b, publish(store, a, b)


def test_queue_chronology_choices_details_and_private_output(terminal, monkeypatch, capsys):
    store, cmd = terminal
    late_a, late_b, _ = pair(store, 1, 5)
    early_a, early_b, early = pair(store, 2, 1)
    _, _, middle = pair(store, 3, 3, distance=5000)
    late = publish(store, late_a, late_b)
    # Publish a distinct assessment for the same pair; only its current row appears.
    newest = publish(store, early_b, early_a, limit=15)
    assert max(early, middle, late) < newest
    assert match_queue.queue_order(store) == (newest, middle, late)
    steps = iter([
        (newest, 'd'), (None, 'synthetic-invalid-input'), (None, 's'),
        (middle, 'c'), (None, 'r'), (late, ' CONFIRM '),
    ])
    transcripts = []

    def respond(prompt):
        expected, answer = next(steps)
        output = capsys.readouterr()
        transcripts.append(output.out)
        assert not output.err
        assert 'Quit (default)' in prompt
        if expected is not None:
            assert f'Assessment #{expected}\n' in output.out
        return answer

    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    transcript = ''.join(transcripts) + capsys.readouterr().out
    for text in ('Confidence:', 'Agreement:', 'Hard conflicts:', 'Gaps / caveats:',
                 'Match confirmation: Applied', 'Match rejected', 'Confirm unavailable',
                 'Choose Confirm, Reject, Skip, Details, or Quit',
                 'End of this match review queue'):
        assert text in transcript
    for private in ('Preview token', 'synthetic-invalid-input', '\x1b', '9000002',
                    'synthetic-label', str(store.path.parent)):
        assert private not in transcript
    with store.connection() as db:
        decisions = db.execute('SELECT action, assessment_id FROM match_decisions ORDER BY id')
        assert list(map(tuple, decisions)) == [('reject', middle), ('confirm', late)]
    assert count(store, 'source_links') == 2
    skipped, = match_queue.queue_order(store)
    assert skipped != newest  # Refreshed assessment, but still the same skipped source pair.
    assert 'stale or no longer available' not in transcript
    monkeypatch.setattr('builtins.input', Mock(return_value='q'))
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    assert f'Assessment #{skipped}\n' in capsys.readouterr().out
    assert count(store, 'match_decisions') == 2


@pytest.mark.parametrize(('answer', 'error', 'code'), [
    ('q', None, 0), ('', None, 0), (None, EOFError, 0), (None, KeyboardInterrupt, 130),
])
def test_queue_quit_eof_and_interrupt_do_not_decide(terminal, monkeypatch, capsys, answer, error,
                                               code):
    store, cmd = terminal
    _, _, subject = pair(store, 1, 1)
    respond = Mock(return_value=answer, side_effect=error)
    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == code
    respond.assert_called_once()
    assert 'no decision made' in capsys.readouterr().out
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0
    assert match_queue.queue_order(store) == (subject,)


@pytest.mark.parametrize(('flags', 'stdin', 'stdout', 'error'), [
    (['--json'], True, True, 'requires terminal input and output'),
    ([], False, True, 'requires terminal input and output'),
    ([], True, False, 'requires terminal input and output'),
    (['--preview'], True, True, 'require an assessment ID'),
    (['--primary', '1'], True, True, 'require an assessment ID'),
    (['--apply', 'a' * 64], True, True, 'require an assessment ID'),
])
def test_no_id_refuses_ambiguous_and_nonterminal_modes(
    terminal, monkeypatch, capsys, flags, stdin, stdout, error,
):
    store, cmd = terminal
    pair(store, 1, 1)
    mock_terminals(monkeypatch, stdin=stdin, stdout=stdout)
    respond = Mock(side_effect=AssertionError('must not prompt'))
    monkeypatch.setattr('builtins.input', respond)
    before = store.path.read_bytes()
    assert main([*cmd, *flags]) == 1
    respond.assert_not_called()
    output = capsys.readouterr()
    assert not output.out and error in output.err
    assert store.path.read_bytes() == before
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0


@pytest.mark.parametrize(('answer', 'change'), [('c', 'evidence'), ('r', 'evidence'),
                                                ('c', 'replacement'), ('r', 'replacement'),
                                                ('c', 'external_decision')])
def test_live_change_cannot_apply_displayed_preview(terminal, monkeypatch, capsys, answer, change):
    store, cmd = terminal
    a, b, subject = pair(store, 1, 1)

    def respond(_):
        assert f'Assessment #{subject}\n' in capsys.readouterr().out
        if change == 'external_decision':
            token = review(store, 'confirm', subject)['preview_token']
            review(store, 'confirm', subject, apply=token)
        else:
            # Both the application lock and a SQLite write are available during input.
            with exclusive_lock(store.path.parent / '.writer.lock'):
                if change == 'evidence':
                    source(store, 'strava', 1, shifted(1), distance=605)
                else:
                    assert publish(store, b, a, refresh=False) != subject
        return answer

    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    output = capsys.readouterr().out
    assert 'stale or no longer available; skipped without applying' in output
    assert 'Match confirmation: Applied' not in output and 'Match rejected' not in output
    assert count(store, 'match_decisions') == int(change == 'external_decision')
    assert count(store, 'source_links') == 2 * int(change == 'external_decision')


def test_competitor_import_during_details_requires_fresh_review(terminal, monkeypatch, capsys):
    store, cmd = terminal
    _, _, subject = pair(store, 1, 1)
    before, = current_listing(store)['assessments']
    assert before['assessment_status'] == 'current' and before['id'] == subject
    assert before['ambiguity'] == 'none_detected'

    def respond(_):
        output = capsys.readouterr().out
        assert f'Assessment #{subject}\n' in output
        if 'Gaps / caveats:' not in output:
            return 'd'
        with exclusive_lock(store.path.parent / '.writer.lock'):
            source(store, 'coros', 2, shifted(1))
        stale, = current_listing(store)['assessments']
        assert stale['id'] == subject and stale['assessment_status'] == 'stale'
        return 'c'

    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    output = capsys.readouterr().out
    assert 'skipped without applying' in output and 'Rerun coaching matches confirm' in output
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0

    monkeypatch.setattr('builtins.input', Mock(return_value='q'))
    assert main(cmd) == 0
    assert f'Assessment #{subject}\n' not in capsys.readouterr().out
    assert len(match_queue.queue_order(store)) == 2
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0


def test_queue_token_rejects_same_assessment_republished_in_new_pool(
    terminal, monkeypatch, capsys,
):
    store, cmd = terminal
    a, b, subject = pair(store, 1, 1)

    def respond(_):
        assert f'Assessment #{subject}\n' in capsys.readouterr().out
        source(store, 'coros', 2, shifted(5))
        assert publish(store, a, b) == subject
        current, = current_listing(store)['assessments']
        assert current['id'] == subject and current['assessment_status'] == 'current'
        return 'c'

    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    assert 'skipped without applying' in capsys.readouterr().out
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0


def test_shared_source_never_applies_pre_link_assessment(terminal, monkeypatch, capsys):
    store, cmd = terminal
    a, b, _ = pair(store, 1, 1)
    c = source(store, 'coros', 2, shifted(1))
    second = publish(store, a, c)
    first = publish(store, a, b)
    assert match_queue.queue_order(store) == (first, second)
    outputs = []

    def respond(_):
        outputs.append(capsys.readouterr().out)
        return next(choices)

    choices = iter(('c', 'q'))
    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    initial, refreshed = outputs
    assert f'Assessment #{first}\n' in initial
    assert 'Confirm: create a canonical activity' in initial
    assert 'Ambiguity: Multiple plausible candidates' in initial
    assert 'Confirm: attach to canonical activity' in refreshed
    assert 'Ambiguity: Not fully assessed' in refreshed
    assert 'stale or no longer available' not in refreshed
    newest, = match_queue.queue_order(store)
    assert newest != second and f'Assessment #{newest}\n' in refreshed
    match, = current_listing(store)['assessments']
    assert match['id'] == newest and match['assessment_status'] == 'current'
    assert count(store, 'match_decisions') == 1
    assert count(store, 'source_links') == 2
    with store.connection() as db:
        linked = {item[0] for item in db.execute('SELECT source_record_id FROM source_links')}
        assert linked == {a, b}


def test_confirms_three_disjoint_pairs_in_start_order(terminal, monkeypatch, capsys):
    store, cmd = terminal
    late = pair(store, 1, 5)[:2]
    early = pair(store, 2, 1)[:2]
    middle = pair(store, 3, 3)[:2]
    respond = Mock(side_effect=('c', 'c', 'c'))
    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    output = capsys.readouterr().out
    assert respond.call_count == output.count('Match confirmation: Applied') == 3
    assert output.count('\n' + '-' * 72 + '\n') == 3
    assert 'End of this match review queue' in output and 'stale' not in output
    with store.connection() as db:
        decisions = db.execute('SELECT pair_low, pair_high FROM match_decisions ORDER BY id')
        assert list(map(tuple, decisions)) == [early, middle, late]
    assert count(store, 'source_links') == 6


def test_startup_finishes_partial_refresh_before_prompting(terminal, monkeypatch, capsys):
    store, cmd = terminal
    late_a, late_b, late = pair(store, 1, 5)
    early_a, early_b, _ = pair(store, 2, 1)
    _, _, subject = pair(store, 3, 0)
    token = review(store, 'confirm', subject)['preview_token']
    review(store, 'confirm', subject, apply=token)
    assert drain_matching(store, limit=1)['more']
    assert match_queue.queue_order(store) == (late,)
    monkeypatch.setattr('builtins.input', Mock(side_effect=('s', 'q')))
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    output = capsys.readouterr().out
    with store.connection() as db:
        for low, high, subject in db.execute('SELECT pair_low, pair_high, assessment_id '
                                             'FROM match_current_pairs'):
            if (low, high) == (early_a, early_b):
                early = subject
            if (low, high) == (late_a, late_b):
                late = subject
    assert output.index(f'Assessment #{early}\n') < output.index(f'Assessment #{late}\n')
    assert count(store, 'match_decisions') == 1


@pytest.mark.parametrize('budget', ['admissions', 'time'])
def test_refresh_budget_stops_once_without_prompting_partial_queue(
    terminal, monkeypatch, capsys, budget,
):
    store, cmd = terminal
    pair(store, 1, 1)
    pair(store, 2, 3)
    pair(store, 3, 5)
    if budget == 'admissions':
        monkeypatch.setattr(match_queue_cli, 'REFRESH_ADMISSIONS', 1)
    else:
        # Permit the first drain call, then model that it used all remaining refresh time.
        from time import monotonic

        start = monotonic()
        monkeypatch.setattr(match_queue_cli, 'monotonic', Mock(side_effect=(start, start + 6)))
        monkeypatch.setattr(match_queue_cli, 'MAX_SOURCES', 1)
    respond = Mock(side_effect=('c',))
    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 0
    output = capsys.readouterr().out
    respond.assert_called_once()
    assert output.count('refresh is incomplete') == 1
    assert 'until more is false' in output
    assert 'stale' not in output and 'End of this match review queue' not in output
    assert count(store, 'match_decisions') == 1
    assert count(store, 'source_links') == 2


def test_missing_starts_sort_last_and_ties_use_local_ids(terminal):
    store, _ = terminal
    missing_a = source(store, 'strava', 1, None)
    missing_b = source(store, 'coros', 1, None)
    missing = publish(store, missing_a, missing_b, known=(missing_b,))
    a = source(store, 'strava', 2, shifted(1))
    b = source(store, 'coros', 2, shifted(1))
    c = source(store, 'coros', 3, shifted(1))
    later_id_pair = publish(store, c, a)
    earlier_id_pair = publish(store, b, a)
    assert publish(store, missing_a, missing_b, known=(missing_b,)) == missing
    # Known unanchored pairs are normally withdrawn; simulate an active publication.
    with store.connection() as db:
        db.execute('UPDATE match_current_pairs SET active=1 WHERE assessment_id=?', (missing,))
    assert missing < later_id_pair
    assert match_queue.queue_order(store) == (earlier_id_pair, later_id_pair, missing)


def test_bounded_scan_across_pages_and_exact_cap(terminal, monkeypatch, capsys):
    store, cmd = terminal
    late_a, late_b, _ = pair(store, 1, 4)
    _, _, early = pair(store, 2, 1)
    late = publish(store, late_a, late_b)
    monkeypatch.setattr(match_queue, 'PAGE_SIZE', 1)
    monkeypatch.setattr(match_queue, 'SCAN_CAP', 2)
    assert match_queue.queue_order(store) == (early, late)
    pair(store, 3, 0)
    respond = Mock(side_effect=AssertionError('must not prompt on an incomplete ordering'))
    monkeypatch.setattr('builtins.input', respond)
    mock_terminals(monkeypatch)
    assert main(cmd) == 1
    respond.assert_not_called()
    output = capsys.readouterr()
    assert 'scan limit reached; cannot establish chronological order' in output.err
    assert not output.out
    assert count(store, 'match_decisions') == count(store, 'source_links') == 0
