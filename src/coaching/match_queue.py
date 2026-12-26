"""Bounded chronological selection and snapshot previews for terminal match review."""

from . import match_service as matching
from .live_fit import _namespace
from .match_activity import activity_context
from .match_decisions import HardMatchConflict, _assessment, _current, _rejection, _review
from .match_freshness import is_current, pool_snapshot, source_work
from .match_output import _COLUMNS, text_context
from .match_service import MatchError
from .match_work import matching_pending

PAGE_SIZE = 32
SCAN_CAP = 512


def _ordered(db, seen):
    pool = pool_snapshot(db)
    if pool[1]:
        return []
    keys = []
    scanned = 0
    cursor = (0, 0)
    while True:
        # Seek on the existing pair primary key. Page the entire projection before
        # filtering so inactive or stale rows also count toward the work bound.
        rows = db.execute('''SELECT pair_low, pair_high, assessment_id, active, generation
                             FROM match_current_pairs WHERE (pair_low, pair_high)>(?,?)
                             ORDER BY pair_low, pair_high LIMIT ?''',
                          (*cursor, min(PAGE_SIZE, SCAN_CAP - scanned + 1))).fetchall()
        scanned += len(rows)
        if scanned > SCAN_CAP:
            raise MatchError('Review queue scan limit reached; cannot establish chronological '
                             'order. Review a specific assessment ID instead.')
        if not rows:
            return sorted(keys)
        for low, high, subject, active, revision in rows:
            if active and revision == pool[0] and (low, high) not in seen:
                key = _order_key(db, subject, low, high, revision, pool)
                if key is not None:
                    keys.append(key)
        cursor = (rows[-1]['pair_low'], rows[-1]['pair_high'])


def _order_key(db, subject, low, high, revision, pool):
    row = db.execute(f'SELECT {_COLUMNS} FROM match_assessments WHERE id=?', (subject,)).fetchone()
    if row is None or row['rules_version'] != matching.RULES_VERSION:
        return None
    links, inputs, fresh, evidence_key = _current(db, row)
    if not fresh or all(link is not None for link in links):
        return None
    prior = _rejection(db, (low, high), evidence_key)
    if prior is not None and prior['evidence_key'] == evidence_key:
        return None
    work = [source_work(db, row[f'{side}_id']) for side in ('source', 'candidate')]
    if not is_current(row, revision, pool, links, inputs, work, row['payload']):
        return None
    starts = [item.data['start'] for item in inputs if item.data['start'] is not None]
    return not starts, min(starts, default=0), low, high, subject


def queue_next(store, seen):
    """Return (refresh needed, next preview), from one read snapshot closed before input."""
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute('BEGIN')
        if not matching.enabled(db):
            raise MatchError('Local matching requires migration. Run coaching init separately.')
        if matching_pending(db):
            return True, None
        ordered = _ordered(db, seen)
        if not ordered:
            return False, None
        _, _, low, high, subject = ordered[0]
        reject, confirm = _preview(db, subject)
        return False, ((low, high), subject, reject, confirm)


def _preview(db, subject):
    reject = _review(db, 'reject', subject, queue=True)
    try:
        confirm = _review(db, 'confirm', subject, queue=True)
    except HardMatchConflict:
        confirm = None
    row = _assessment(db, subject)
    context = text_context(db, {**dict(row), 'payload': row['result_json']}, activity_context(db))
    reject['assessment'].update(context)
    if confirm is not None:
        confirm['assessment'].update(context)
    return reject, confirm


def queue_order(store):
    """Inspect the order of currently published pairs, without running any work."""
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute('BEGIN')
        if not matching.enabled(db):
            raise MatchError('Local matching requires migration. Run coaching init separately.')
        return tuple(key[-1] for key in _ordered(db, ()))
