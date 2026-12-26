"""One explicit terminal choice per displayed pair."""

from .match_decisions import review
from .match_queue import queue_order, queue_preview
from .match_service import MatchError
from .review_text import confirmation_text, queue_match_text

_REFRESH = 'Refresh matching with coaching matches drain, then rerun coaching matches confirm.'
_STALE = f'Match preview is stale or no longer available; skipped without applying. {_REFRESH}'
_PROMPT = '[c] Confirm  [r] Reject  [s] Skip  [d] Details  [q] Quit (default): '


def run_queue(store, *, timezone):
    subjects = queue_order(store)
    if not subjects:
        print(f'No current unresolved match pairs available for review. {_REFRESH}')
        return 0
    for subject in subjects:
        try:
            reject, confirm = queue_preview(store, subject)
        except MatchError:
            print(_STALE)
            continue
        match = reject['assessment']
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
                break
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
            else:
                if action == 'confirm':
                    print(confirmation_text(result))
                else:
                    print(f"Match rejected. Decision: #{result['decision_id']}")
            break
    print('End of this match review queue. Run again to revisit skipped or refreshed pairs.')
    return 0
