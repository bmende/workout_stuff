"""Schema 8: private COROS discovery receipts and identity-bound FIT work."""

import json
from datetime import datetime

FIT_SPORTS = frozenset({100, 101, 102, 103, 200})
MAX_ATTEMPTS = 5

MIGRATION_8 = """
CREATE TABLE coros_history_observations (
    id INTEGER PRIMARY KEY,
    observed_at REAL NOT NULL,
    arguments_json TEXT NOT NULL,
    response_sha256 TEXT NOT NULL,
    response_path TEXT NOT NULL,
    record_count INTEGER NOT NULL,
    coverage TEXT NOT NULL CHECK (coverage IN ('unknown', 'possibly_truncated'))
);
CREATE TABLE coros_fit_jobs (
    source_id INTEGER PRIMARY KEY REFERENCES source_records(id),
    label_id TEXT NOT NULL,
    sport_type INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'requested', 'retry', 'blocked', 'exhausted', 'completed'
    )),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    discovered_at REAL NOT NULL,
    due_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    reason TEXT,
    UNIQUE (label_id, sport_type)
);
CREATE INDEX coros_fit_jobs_due ON coros_fit_jobs (due_at, discovered_at, source_id)
    WHERE state IN ('pending', 'requested', 'retry');
CREATE TRIGGER coros_fit_jobs_identity_insert BEFORE INSERT ON coros_fit_jobs
WHEN NOT EXISTS (SELECT 1 FROM source_records WHERE id=NEW.source_id AND provider='coros'
    AND external_id=NEW.label_id AND sport=CAST(NEW.sport_type AS TEXT))
BEGIN
    SELECT RAISE(ABORT, 'COROS job source identity mismatch');
END;
CREATE TRIGGER coros_fit_jobs_identity_update BEFORE UPDATE OF source_id, label_id, sport_type
ON coros_fit_jobs
BEGIN
    SELECT RAISE(ABORT, 'COROS job identity is immutable');
END;
"""


def _epoch(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError
    return stamp.timestamp()


def migrate_legacy_coro_jobs(db):
    """Copy only intact exact-pair retry records; never infer FIT completion."""
    from .legacy_fit import _Unresolved
    from .live_fit import checked_source

    for key, raw, updated_at in db.execute(
        "SELECT key, value_json, updated_at FROM state WHERE key GLOB 'coros:scheduled_fit:*'"
    ):
        try:
            label, sport_text = key.removeprefix('coros:scheduled_fit:').rsplit(':', 1)
            sport = int(sport_text)
            if not label or sport not in FIT_SPORTS or str(sport) != sport_text:
                continue
            value = json.loads(raw)
            attempts, old_state = value['attempts'], value['status']
            if type(attempts) is not int or not 1 <= attempts <= MAX_ATTEMPTS:
                continue
            if old_state not in ('requested', 'retry', 'exhausted', 'downloaded'):
                continue
            when = _epoch(updated_at)
            due = value.get('retry_after', when if old_state == 'downloaded' else None)
            if type(due) not in (int, float) or not 0 <= due <= 253402300799:
                continue
            source_id = checked_source(db, {'labelId': label, 'sportType': sport})
        except (
            ValueError, TypeError, KeyError, OverflowError, OSError, RecursionError, _Unresolved,
        ):
            continue
        # A last interrupted/downloaded attempt must still be checked by the live writer.
        state = 'exhausted' if old_state == 'exhausted' else (
            'requested' if old_state == 'requested' else 'retry'
        )
        db.execute(
            'INSERT INTO coros_fit_jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (source_id, label, sport, state, attempts, when, due, when, 'legacy_retry'),
        )
