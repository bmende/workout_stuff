"""Bounded, provider-free processing of committed acquisition changes."""

import time
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from sqlite3 import Error as SQLiteError

from . import match_service as matching
from .evidence_service import EvidenceError, _build
from .legacy_fit import _Unresolved
from .live_fit import LiveFitError, _migrated_namespace, _namespace
from .locks import ProcessLocked
from .match_heads import enabled, head
from .match_work_schema import ADVANCE, generation

DEFAULT_SOURCES = 8
MAX_SOURCES = 20
PAIR_PAGE = 8
ADMISSION_SECONDS = 3
MAX_ATTEMPTS = 3
_deferred_store = ContextVar('deferred_matching_store', default=None)


def _seed(db, limit):
    cursor, through = db.execute('SELECT cursor,through_id FROM match_reconcile').fetchone()
    if through is None:
        through = db.execute('SELECT coalesce(max(id),0) FROM source_records').fetchone()[0]
    # Page across local IDs, including other providers, to bound scan work.
    rows = db.execute('SELECT id,provider FROM source_records WHERE id>? AND id<=? '
                      'ORDER BY id LIMIT ?', (cursor, through, limit + 1)).fetchall()
    for source, provider in rows[:limit]:
        if provider in ('strava', 'coros'):
            # Recheck completed inputs, but never erase an in-flight cursor,
            # reservation, or terminal failure during repeated reconciliation.
            db.execute('''INSERT INTO match_work(source_id,served)
                          VALUES (?,(SELECT coalesce(max(served),0)+1 FROM match_work))
                          ON CONFLICT(source_id) DO UPDATE SET state='pending',recheck=1
                          WHERE match_work.state='complete' ''', (source,))
    more = len(rows) > limit
    db.execute('UPDATE match_reconcile SET cursor=?,through_id=?',
               (rows[limit - 1][0], through) if more else (0, None))
    return {'scanned': min(limit, len(rows)), 'more': more}


def _known(db, source, cursor, through):
    result = set()
    for first, second in (('source_id', 'candidate_id'), ('candidate_id', 'source_id')):
        last = cursor
        for _ in range(PAIR_PAGE + 1):
            row = db.execute(f'SELECT {second} FROM match_assessments WHERE {first}=? '
                             f'AND {second}>? AND {second}<=? ORDER BY {second} LIMIT 1',
                             (source, last, through)).fetchone()
            if row is None:
                break
            last = row[0]
            if matching._id(last):
                result.add(last)
    return sorted(result)[:PAIR_PAGE + 1]


def _normalize(db, namespace, source, provider):
    ref, reason = head(db, source, provider, schema12=True)
    if reason:
        return ref, reason
    db.execute('SAVEPOINT normalize_current')
    try:
        with ExitStack() as files:
            _build(db, namespace, files, source, ref, provider == 'strava')
    except EvidenceError as exc:
        message = str(exc)
        if message == 'Unsupported compressed FIT evidence timestamp':
            reason = 'unsupported_fit_timestamp'
        elif 'budget' in message or 'oversized' in message:
            reason = 'evidence_budget'
        else:
            reason = 'invalid_evidence'
    except (_Unresolved, LiveFitError, OSError):
        reason = 'unverified_fit'
    if reason:
        db.execute('ROLLBACK TO normalize_current')
    db.execute('RELEASE normalize_current')
    return ref, reason or 'detailed'


def _step(namespace, job):
    source = job['source_id']
    with namespace.connection() as db:
        db.execute('BEGIN IMMEDIATE')
        provider = matching._source(db, source)[0]
        evidence = job['evidence_state']
        marker = db.execute('SELECT marker_revision FROM match_pool').fetchone()[0]
        marker = marker if provider == 'coros' else None
        if evidence == 'pending' or job['recheck'] or marker != job['marker_revision']:
            before = matching._input(db, source, provider).refs()
            old_revision = generation(db)
            ref, evidence = _normalize(db, namespace, source, provider)
            db.execute('''UPDATE match_work SET input_id=?, evidence_state=?, recheck=0,
                          marker_revision=? WHERE source_id=?''', (ref, evidence, marker, source))
            if evidence == 'detailed' and matching._input(db, source, provider).limitations:
                evidence = 'invalid_evidence'
                db.execute('UPDATE match_work SET evidence_state=? WHERE source_id=?',
                           (evidence, source))
            if (old_revision == generation(db)
                    and before != matching._input(db, source, provider).refs()):
                db.execute(ADVANCE)
        cursor, through = job['pair_cursor'], job['pair_through']
        # Finish the bounded pass even under sustained unrelated mutations. Its
        # original revision keeps mixed-revision pages stale and queues a follow-up.
        revision = job['generation'] if through is not None else generation(db)
        if through is None:
            through = db.execute('SELECT coalesce(max(id),0) FROM source_records').fetchone()[0]
        known = _known(db, source, cursor, through)
        report = matching._assess(db, source, known=known[:PAIR_PAGE], publish_generation=revision)
        more = len(known) > PAIR_PAGE
        reason = 'pair_page' if more else ('candidate_cap' if report['candidate_cap_reached']
                                            else None)
        db.execute('''UPDATE match_work SET state=?, attempts=0, generation=?, pair_cursor=?,
                      pair_through=?, reason=? WHERE source_id=?''',
                   ('partial' if more else 'complete', revision,
                    known[PAIR_PAGE - 1] if more else 0, through if more else None, reason, source))
        return len(report['assessments']), evidence


def _next_job(db):
    pending = db.execute('''SELECT * FROM match_work
                            WHERE state IN ('pending','processing') AND pair_through IS NULL
                            ORDER BY served,source_id LIMIT 1''').fetchone()
    continuation = db.execute('''SELECT * FROM match_work
                                 WHERE state IN ('partial','processing')
                                   AND pair_through IS NOT NULL
                                 ORDER BY served,source_id LIMIT 1''').fetchone()
    revision, refresh_turn, continue_turn = db.execute(
        'SELECT generation,refresh_turn,continue_turn FROM match_pool').fetchone()
    active = (continuation or pending) if continue_turn else (pending or continuation)
    refresh = db.execute('''SELECT * FROM match_work
                            WHERE state='complete' AND generation<?
                            ORDER BY generation,served,source_id LIMIT 1''', (revision,)).fetchone()
    return (refresh or active) if refresh_turn else (active or refresh)


def _run(namespace, limit, reconcile, *, deadline=None, stop_on_failure=False):
    if deadline is None or not stop_on_failure:
        batch_deadline = time.monotonic() + ADMISSION_SECONDS
        deadline = batch_deadline if deadline is None else min(batch_deadline, deadline)
    report = dict(processed=0, assessments=0, evidence={}, exhausted=0, errors=0, admitted=0,
                  refresh_admitted=0)
    with namespace.connection() as db:
        db.execute('BEGIN IMMEDIATE')
        db.execute('''UPDATE match_pool SET rules_version=?, generation=generation+1
                      WHERE rules_version IS NOT ?''', (matching.RULES_VERSION,) * 2)
        if reconcile:
            report['reconcile'] = _seed(db, limit)
    for _ in range(limit):
        if time.monotonic() >= deadline:
            report['stop'] = 'time_budget'
            break
        with namespace.connection() as db:
            db.execute('BEGIN IMMEDIATE')
            job = _next_job(db)
            if job is None:
                break
            if time.monotonic() >= deadline:
                report['stop'] = 'time_budget'
                break
            source = job['source_id']
            report['admitted'] += 1
            refreshing = job['state'] == 'complete'
            report['refresh_admitted'] += refreshing
            # Give the other class the next turn, even across one-step drains.
            db.execute('''UPDATE match_pool SET refresh_turn=?,
                          continue_turn=CASE WHEN ? THEN continue_turn ELSE ? END''',
                       (int(not refreshing), refreshing, int(job['pair_through'] is None)))
            if job['attempts'] >= MAX_ATTEMPTS:
                db.execute("UPDATE match_work SET state='exhausted',reason='attempt_limit' "
                           "WHERE source_id=?", (source,))
                report['exhausted'] += 1
                if stop_on_failure:
                    report['stop'] = 'exhausted_work'
                    break
                continue
            db.execute('''UPDATE match_work SET state='processing', attempts=attempts+1,
                          served=(SELECT coalesce(max(served),0)+1 FROM match_work),
                          reason='interrupted' WHERE source_id=?''', (source,))
        try:
            count, evidence = _step(namespace, job)
        except Exception:
            # This is the per-source failure boundary, outside the rolled-back
            # step. Retain its durable reservation without exposing exceptions.
            with namespace.connection() as db:
                db.execute("UPDATE match_work SET reason='processing_error' WHERE source_id=?",
                           (source,))
            report['errors'] += 1
            if stop_on_failure:
                report['stop'] = 'processing_error'
                break
            continue
        report['processed'] += 1
        report['assessments'] += count
        report['evidence'][evidence] = report['evidence'].get(evidence, 0) + 1
    with namespace.connection() as db:
        report['more'] = _next_job(db) is not None
    if report['more'] and 'stop' not in report:
        report['stop'] = 'source_budget'
    return report


def work_status(store, *, limit=DEFAULT_SOURCES, after=0):
    """Page durable local processing status, including inputs with no suggestions."""
    if (type(limit) is not int or not 1 <= limit <= MAX_SOURCES
            or type(after) is not int or not 0 <= after < 2**63):
        raise matching.MatchError('Invalid matching work bounds')
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        if not enabled(db):
            return {'status': 'migration_required', 'work': [], 'next_after': None}
        rows = db.execute('''SELECT source_id,state,evidence_state,reason,attempts FROM match_work
                             WHERE source_id>? ORDER BY source_id LIMIT ?''',
                          (after, limit + 1)).fetchall()
        return {'work': [dict(r) for r in rows[:limit]],
                'next_after': rows[limit - 1]['source_id'] if len(rows) > limit else None}


def matching_pending(db):
    """Check refresh readiness in the caller's read snapshot."""
    rules, = db.execute('SELECT rules_version FROM match_pool').fetchone()
    return rules != matching.RULES_VERSION or _next_job(db) is not None


def drain_matching(store, *, limit=DEFAULT_SOURCES, reconcile=False, migrate=False, deadline=None):
    """Run locally, optionally capping admissions at a caller's monotonic deadline."""
    if type(limit) is not int or not 1 <= limit <= MAX_SOURCES:
        raise matching.MatchError('Invalid matching work limit')
    try:
        with _migrated_namespace(store, migrate=migrate) as namespace:
            with namespace.connection() as db:
                if not enabled(db):
                    return {'stop': 'migration_required'}
            return _run(namespace, limit, reconcile, deadline=deadline)
    except ProcessLocked:
        return {'stop': 'locked'}
    except (LiveFitError, OSError, SQLiteError, _Unresolved):
        return {'stop': 'storage_unavailable'}


@contextmanager
def defer_callback_matching(store):
    """A scheduler batch owns the single post-acquisition drain for this store."""
    token = _deferred_store.set(store.path.absolute())
    try:
        yield
    finally:
        _deferred_store.reset(token)


def sync_matching(store):
    """Boundary for provider workflows: local failures cannot replace their outcome."""
    try:
        return drain_matching(store)
    except Exception:
        return {'stop': 'processing_error'}


def after_acquisition(store):
    if _deferred_store.get() == store.path.absolute():
        return {}
    return {'matching': sync_matching(store)}
