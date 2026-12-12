"""Atomic history projection and FIT enqueue; callers own the writer lock."""

import json

from .coros_queue_schema import FIT_SPORTS
from .legacy_fit import _Unresolved
from .live_fit import checked_source
from .storage import utc_now


def persist_history(store, arguments, activities, provenance, now):
    count = len(activities)
    coverage = 'possibly_truncated' if count >= arguments['limit'] else 'unknown'
    unsupported = conflicts = queued = 0
    with store.connection() as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        for activity in activities:
            label, sport = activity['labelId'], activity['sportType']
            source_id = store.upsert_source(
                'coros', label, activity, sport=str(sport), connection=db,
                provenance={'origin': 'coros_history', **provenance},
            )
            try:
                checked_source(db, activity)
            except _Unresolved:
                conflicts += 1
                db.execute(
                    "UPDATE coros_fit_jobs SET state='blocked', reason='identity', updated_at=? "
                    'WHERE source_id=?', (now, source_id),
                )
                continue
            if sport not in FIT_SPORTS:
                unsupported += 1
                continue
            queued += db.execute(
                '''INSERT INTO coros_fit_jobs
                       (source_id,label_id,sport_type,state,discovered_at,due_at,updated_at)
                   VALUES (?,?,?,'pending',?,?,?) ON CONFLICT(source_id) DO NOTHING''',
                (source_id, label, sport, now, now, now),
            ).rowcount
        db.execute(
            'INSERT INTO coros_history_observations VALUES (NULL,?,?,?,?,?,?)',
            (now, json.dumps(arguments), provenance['sha256'], provenance['path'], count, coverage),
        )
        db.execute(
            '''INSERT INTO state VALUES ('coros:last_history',?,?) ON CONFLICT(key)
               DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at''',
            (json.dumps({'provenance': provenance, 'count': count}), utc_now()),
        )
    return dict(state=coverage, count=count, limit=arguments['limit'], queued=queued,
                unsupported=unsupported, conflicts=conflicts)
