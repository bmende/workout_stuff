"""Persistent admission for at most 50 FIT tool calls in a rolling day."""

import json
import math

from .storage import utc_now


class CorosCommandError(RuntimeError):
    """A non-sensitive command error suitable for a CLI caller."""

DAY = 86400
LIMIT = 50
_MAX_TIME = 253402300799
_KEY = 'coros:fit_quota'


class CorosFitQuotaExceeded(CorosCommandError):
    """No FIT request was admitted."""

    def __init__(self, retry_at=None):
        super().__init__('COROS FIT quota or clock guard blocked a request')
        self.retry_at = retry_at


def _time(value):
    return type(value) in (int, float) and 0 <= value <= _MAX_TIME


def _reservations(previous, now):
    if 'reservations' in previous:
        high = previous['high_water']
        stamps = previous['reservations']
        if (
            not _time(high) or not isinstance(stamps, list) or len(stamps) > LIMIT
            or not all(_time(stamp) and stamp <= high for stamp in stamps)
            or stamps != sorted(stamps)
        ):
            raise ValueError
    else:
        high, count = previous['started_at'], previous['attempts']
        if not _time(high) or type(count) is not int or not 0 <= count <= LIMIT:
            raise ValueError
        # The old counter has no individual times: use its last possible boundary.
        # A fixed-window reset could have discarded prior reservations just before
        # started_at. Do not admit anything until those hidden calls must have aged out.
        if now < high + DAY:
            raise CorosFitQuotaExceeded(high + DAY)
        stamps = [high + DAY] * count
    if now < high:
        raise CorosFitQuotaExceeded(high)
    return [stamp for stamp in stamps if stamp > now - DAY]


def reserve_fit(store, now, on_admit=None):
    """Persist the reservation before invoking MCP; optionally reserve job in same commit."""
    if not _time(now) or not math.isfinite(now):
        raise CorosFitQuotaExceeded()
    with store.connection() as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        row = db.execute('SELECT value_json FROM state WHERE key=?', (_KEY,)).fetchone()
        try:
            stamps = _reservations(json.loads(row[0]), now) if row else []
        except (KeyError, TypeError, ValueError, RecursionError):
            raise CorosFitQuotaExceeded() from None
        blocked = len(stamps) >= LIMIT
        if not blocked:
            stamps.append(now)
            if on_admit is not None:
                on_admit(db, now)
        db.execute(
            '''INSERT INTO state VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET
               value_json=excluded.value_json, updated_at=excluded.updated_at''',
            (_KEY, json.dumps({'reservations': stamps, 'high_water': now}), utc_now()),
        )
    if blocked:
        raise CorosFitQuotaExceeded(stamps[0] + DAY)
    return len(stamps)
