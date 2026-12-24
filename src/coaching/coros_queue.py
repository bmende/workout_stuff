"""Bounded COROS acquisition shared by manual commands and the scheduler."""

import math
import time

from .coros_commands import _LOCK, CorosCommandError, CorosToolError, _history_arguments
from .coros_connection import CorosAuthError, CorosConnectionError, CorosCooldown, CorosSchemaError
from .coros_fit import CorosFitBlocked, fetch_fit
from .coros_queue_schema import MAX_ATTEMPTS
from .coros_quota import CorosFitQuotaExceeded
from .coros_transport import CorosBudgetStop
from .downloads import DownloadError

DEFAULT_ATTEMPTS = 5
MAX_BATCH_ATTEMPTS = 10
ADMISSION_SECONDS = 180


def _drain(commands, limit, deadline):
    store = commands.store
    counts = dict(attempted=0, downloaded=0, verified=0, retry=0, blocked=0, exhausted=0)
    stop = None
    # Cap local work independently of requests (including verification of existing bytes).
    with store.connection() as db:
        jobs = db.execute(
            """SELECT * FROM coros_fit_jobs WHERE state IN ('pending','requested','retry')
               AND due_at<=? ORDER BY due_at,discovered_at,source_id LIMIT ?""",
            (commands.clock(), 2 * limit + 1),
        ).fetchall()
    for index, job in enumerate(jobs):
        if time.monotonic() >= deadline or index >= 2 * limit or counts['attempted'] >= limit:
            stop = ('budget', None)
            break
        source_id, attempts = job['source_id'], job['attempts']
        pair = {'labelId': job['label_id'], 'sportType': job['sport_type']}

        def admit(db, now, observation_id, *, source_id=source_id):
            nonlocal attempts
            attempts += 1
            db.execute(
                """UPDATE coros_fit_jobs SET state='requested', attempts=?, updated_at=?,
                   due_at=?, reason='interrupted', request_observation_id=? WHERE source_id=?""",
                (attempts, now, now + min(300 * 2 ** (attempts - 1), 3600),
                 observation_id, source_id),
            )

        try:
            result = fetch_fit(commands, pair=pair, source_id=source_id, on_admit=admit,
                               allow_request=attempts < MAX_ATTEMPTS)
        except (CorosFitQuotaExceeded, CorosAuthError, CorosCooldown, CorosBudgetStop) as exc:
            # Rolling quota denial happens before the job reservation. Provider-wide
            # blocks may be returned by an admitted transport: retain that quota slot.
            counts['attempted'] += attempts - job['attempts']
            stop = _stop(exc)
            break
        except CorosFitBlocked as exc:
            state, reason = 'blocked', exc.reason
        except CorosSchemaError:
            state, reason = 'blocked', 'schema'
        except (CorosToolError, CorosConnectionError, OSError):
            state = 'exhausted' if attempts >= MAX_ATTEMPTS else 'retry'
            reason = 'transient'
        except (CorosCommandError, DownloadError):
            state, reason = 'blocked', 'schema_or_delivery'
        else:
            state = None
            if result['status'] == 'attempt_limit':
                state, reason = 'exhausted', 'attempt_limit'
            else:
                outcome = 'verified' if result['status'] == 'already_downloaded' else 'downloaded'
                counts[outcome] += 1
        counts['attempted'] += attempts - job['attempts']
        if state is not None:
            counts[state] += 1
            now = commands.clock()
            with store.connection() as db:
                db.execute(
                    '''UPDATE coros_fit_jobs SET state=?, reason=?, updated_at=?, due_at=?
                       WHERE source_id=?''',
                    (state, reason, now, now + min(300 * 2 ** max(attempts - 1, 0), 3600),
                     source_id),
                )
    return counts, stop


def _stop(exc):
    if isinstance(exc, CorosBudgetStop):
        return 'budget', exc.reason
    if isinstance(exc, CorosAuthError):
        return 'authorization', None
    return ('fit_quota' if isinstance(exc, CorosFitQuotaExceeded) else 'provider_cooldown',
            exc.retry_at)


def sync_coros(commands, *, start=None, end=None, limit=20, sport_type_codes=None,
               max_attempts=DEFAULT_ATTEMPTS):
    """With both dates supplied, discover once; with neither, drain only."""
    if type(max_attempts) is not int or not 1 <= max_attempts <= MAX_BATCH_ATTEMPTS:
        raise CorosCommandError('COROS attempt limit must be between 1 and 10')
    discover = start is not None or end is not None
    if discover:
        _history_arguments(start, end, limit, sport_type_codes)
    with _LOCK, commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            deadline = time.monotonic() + ADMISSION_SECONDS
            coverage = {'state': 'not_requested'}
            stop = None
            if discover:
                try:
                    _, coverage = commands.discover(start, end, limit=limit,
                                                    sport_type_codes=sport_type_codes)
                except CorosBudgetStop as exc:
                    stop = _stop(exc)
                    coverage = {'state': 'deferred', 'reason': 'budget', 'limit': limit}
                except (CorosAuthError, CorosCooldown) as exc:
                    stop = _stop(exc)
                    coverage = {'state': 'blocked', 'reason': stop[0], 'limit': limit}
                except (CorosToolError, CorosConnectionError) as exc:
                    state = 'blocked' if isinstance(exc, CorosSchemaError) else 'error'
                    coverage = dict(state=state, reason='discovery_failed', limit=limit)
                except CorosCommandError:
                    coverage = {'state': 'blocked', 'reason': 'schema_or_storage', 'limit': limit}
            counts = dict(attempted=0, downloaded=0, verified=0, retry=0, blocked=0, exhausted=0)
            if stop is None:
                counts, stop = _drain(commands, max_attempts, deadline)
            if commands.budget is not None and commands.budget.cooldown is not None:
                # A session listener/cleanup can get 429 after an RPC succeeded.
                stop = _stop(commands.budget.cooldown)
            with commands.store.connection() as db:
                backlog = dict(db.execute(
                    'SELECT state,count(*) FROM coros_fit_jobs GROUP BY state'
                ))
            result = dict(provider='coros', summaries=coverage.get('count', 0), coverage=coverage,
                          fit_acquisition=counts, backlog=backlog)
            if stop:
                reason, until = stop
                result['stop'] = reason
                if reason == 'budget' and isinstance(until, str):
                    result['budget_reason'] = until
                if type(until) in (int, float) and math.isfinite(until):
                    result['cooldown_until'] = until
            result['provider_failure'] = coverage['state'] in ('error', 'blocked') or bool(
                stop and stop[0] != 'budget'
            )
        finally:
            from .match_work import after_acquisition

            commands.writer_locked = prior
            local = after_acquisition(commands.store)
        return {**result, **local}
