"""Explicit bounded COROS job maintenance; never called by ordinary discovery."""

import time

from .coros_commands import _LOCK, CorosCommandError, CorosToolError, _history_arguments
from .coros_connection import CorosAuthError, CorosConnectionError, CorosCooldown, CorosSchemaError
from .coros_fit import CorosFitBlocked, fetch_fit
from .coros_queue import ADMISSION_SECONDS, _stop
from .coros_quota import CorosFitQuotaExceeded
from .coros_transport import CorosBudgetStop
from .downloads import DownloadError
from .legacy_fit import _Unresolved
from .live_fit import checked_source
from .match_work import after_acquisition


def validate_selection(source_ids):
    if (not isinstance(source_ids, (tuple, list)) or not 1 <= len(source_ids) <= 20
            or any(type(i) is not int or not 1 <= i < 1 << 63 for i in source_ids)
            or len(set(source_ids)) != len(source_ids)):
        raise ValueError('invalid_selection')
    return tuple(source_ids)


def _selected_jobs(db, source_ids, states):
    jobs = []
    for source_id in source_ids:
        row = db.execute(
            'SELECT * FROM coros_fit_jobs WHERE source_id=?', (source_id,),
        ).fetchone()
        if row is None or row['state'] not in states:
            raise ValueError('ineligible_selection')
        pair = {'labelId': row['label_id'], 'sportType': row['sport_type']}
        try:
            if checked_source(db, pair) != source_id:
                raise _Unresolved('source_identity_mismatch')
        except _Unresolved:
            raise ValueError('ineligible_selection') from None
        jobs.append((source_id, pair))
    return jobs


def reset_jobs(namespace, source_ids, *, clock=time.time):
    """Reset only selected terminal failures. The caller owns the writer lock."""
    source_ids = validate_selection(source_ids)
    with namespace.connection() as db:
        db.execute('BEGIN IMMEDIATE')
        jobs = _selected_jobs(db, source_ids, {'blocked', 'exhausted'})
        now = clock()
        db.executemany(
            """UPDATE coros_fit_jobs SET state='pending', attempts=0, reason=NULL,
               due_at=?, updated_at=? WHERE source_id=?""",
            ((now, now, source_id) for source_id, _ in jobs),
        )
    return {'reset': list(source_ids)}


def refresh_status(store, source_ids):
    """Return the latest refresh of each requested source, without provider values."""
    source_ids = validate_selection(source_ids)
    with store.connection() as db:
        return [dict(row) for source_id in source_ids for row in db.execute(
            '''SELECT source_id, id AS refresh_id, state, reason FROM coros_fit_refreshes
               WHERE source_id=? ORDER BY id DESC LIMIT 1''', (source_id,),
        )]


def _refresh_one(commands, source_id, pair, refresh_id):
    def admit(db, now, _observation_id):
        db.execute(
            """UPDATE coros_fit_refreshes SET state='requested', reason='interrupted',
               updated_at=? WHERE id=?""", (now, refresh_id),
        )

    try:
        fetch_fit(commands, pair=pair, source_id=source_id, on_admit=admit, refresh_id=refresh_id)
    except (CorosFitQuotaExceeded, CorosAuthError, CorosCooldown, CorosBudgetStop) as exc:
        return 'deferred', _stop(exc)[0]
    except CorosFitBlocked as exc:
        return 'failed', exc.reason
    except CorosSchemaError:
        return 'failed', 'schema'
    except (CorosToolError, CorosConnectionError, OSError):
        return 'failed', 'transient'
    except (CorosCommandError, DownloadError):
        return 'failed', 'schema_or_delivery'
    return 'completed', None


def refresh_fit(commands, source_ids):
    """One intentional request per completed source, with shared quota and FIT writer."""
    source_ids = validate_selection(source_ids)
    store = commands.store
    with _LOCK, commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            deadline = time.monotonic() + ADMISSION_SECONDS
            with store.connection() as db:
                db.execute('BEGIN IMMEDIATE')
                jobs = _selected_jobs(db, source_ids, {'completed'})
                now = commands.clock()
                work = [(source_id, pair, db.execute(
                    """INSERT INTO coros_fit_refreshes (source_id,started_at,updated_at,state)
                       VALUES (?,?,?,'pending')""", (source_id, now, now),
                ).lastrowid) for source_id, pair in jobs]
            stop = None
            for index, (source_id, pair, refresh_id) in enumerate(work):
                if index >= 10 or time.monotonic() >= deadline:
                    stop = stop or 'budget'
                state, reason = ('deferred', stop) if stop else _refresh_one(
                    commands, source_id, pair, refresh_id,
                )
                if state != 'completed':
                    with store.connection() as db:
                        db.execute(
                            """UPDATE coros_fit_refreshes SET state=?, reason=?, updated_at=?
                               WHERE id=? AND state!='completed'""",
                            (state, reason, commands.clock(), refresh_id),
                        )
                if state == 'deferred':
                    stop = reason
                if commands.budget is not None and commands.budget.cooldown is not None:
                    stop = 'provider_cooldown'
            result = {'refreshes': refresh_status(store, source_ids)}
            if stop:
                result['stop'] = stop
            return result
        finally:
            commands.writer_locked = prior
            after_acquisition(store)


def reconcile_history(commands, *, start, end, limit=20, sport_type_codes=None):
    """Re-observe one supported history window, without resetting or draining jobs."""
    _history_arguments(start, end, limit, sport_type_codes)
    with _LOCK, commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            _, coverage = commands.discover(
                start, end, limit=limit, sport_type_codes=sport_type_codes,
            )
            return {'provider': 'coros', 'coverage': coverage}
        finally:
            commands.writer_locked = prior
            after_acquisition(commands.store)
