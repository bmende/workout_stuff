"""One explicit terminal choice per displayed pair."""

from time import monotonic

from .match_decisions import review
from .match_queue import SCAN_CAP, queue_next
from .match_service import MatchError
from .match_work import MAX_SOURCES, drain_matching
from .review_text import confirmation_text, queue_match_text

_REFRESH = 'Run coaching matches drain until more is false, then rerun coaching matches confirm.'
_STALE = ('Match preview is stale or no longer available; skipped without applying. '
          'Rerun coaching matches confirm to review the current queue.')
_PROMPT = '[c] Confirm  [r] Reject  [s] Skip  [d] Details  [q] Quit (default): '
REFRESH_ADMISSIONS = 80
REFRESH_SECONDS = 6


def run_queue(store, *, timezone):
    seen = set()
    remaining = REFRESH_ADMISSIONS
    seconds = REFRESH_SECONDS
    while True:
        needs_refresh, item = queue_next(store, seen)
        if needs_refresh:
            # Account only for local worker time, never time spent at a prompt.
            if remaining <= 0 or seconds <= 0:
                print(f'Match review stopped: local matching refresh is incomplete. {_REFRESH}')
                return 0
            start = monotonic()
            report = drain_matching(store, limit=min(remaining, MAX_SOURCES),
                                    deadline=start + seconds)
            seconds -= monotonic() - start
            remaining -= report.get('admitted', 0)
            if 'more' not in report:
                print('Match review stopped: local matching refresh could not run. '
                      f'Check storage or wait for another writer, then retry. {_REFRESH}')
                return 0
            if report['exhausted']:
                print('Match review stopped: local matching work reached its retry limit. '
                      'Check coaching matches work before reopening the queue.')
                return 0
            # Always check again in the snapshot used to select the next preview;
            # a drain report cannot account for a more recent store change.
            continue
        if item is None:
            if seen:
                print('End of this match review queue. Run again to revisit skipped pairs.')
            else:
                print('No current unresolved match pairs available for review.')
            return 0
        if len(seen) >= SCAN_CAP:
            print('Match review stopped: session pair limit reached. '
                  'Rerun to review remaining pairs.')
            return 0
        pair, subject, reject, confirm = item
        seen.add(pair)
        outcome = _prompt_pair(store, subject, reject, confirm, timezone=timezone)
        if outcome is not None:
            return outcome


def _prompt_pair(store, subject, reject, confirm, *, timezone):
    match = reject['assessment']
    print('\n' + '-' * 72 + '\n')
    print(queue_match_text(match, timezone=timezone, confirm=confirm), flush=True)
    while True:
        try:
            choice = input(_PROMPT).strip().lower()
        except KeyboardInterrupt:
            print('\nMatch review interrupted; no decision made for this pair.')
            return 130
        except EOFError:
            print('\nMatch review ended; no decision made for this pair.')
            return 0
        if choice in ('', 'q', 'quit'):
            print('Match review ended; no decision made for this pair.')
            return 0
        if choice in ('d', 'details'):
            print(queue_match_text(match, timezone=timezone, confirm=confirm, details=True),
                  flush=True)
            continue
        if choice in ('s', 'skip'):
            return None
        if choice in ('c', 'confirm'):
            if confirm is None:
                print('Confirm unavailable for this pair.')
                continue
            action, preview = 'confirm', confirm
        elif choice in ('r', 'reject'):
            action, preview = 'reject', reject
        else:
            print('Choose Confirm, Reject, Skip, Details, or Quit.')
            continue
        try:
            result = review(store, action, subject, apply=preview['preview_token'], queue=True)
        except MatchError:
            print(_STALE)
            return 0
        if action == 'confirm':
            print(confirmation_text(result))
        else:
            print(f"Match rejected. Decision: #{result['decision_id']}")
        return None
