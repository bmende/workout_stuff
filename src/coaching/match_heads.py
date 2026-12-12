"""Select current evidence without silently substituting an older acquisition."""

from .coros_maintenance_schema import has_current_fit
from .live_fit import _Unresolved, checked_source


def enabled(db):
    return db.execute("SELECT 1 FROM schema_migrations WHERE version=12").fetchone() is not None


def head(db, source, provider, *, schema12):
    if provider == 'strava':
        view = 'match_strava_head' if schema12 else 'strava_current_coherent_snapshots'
        row = db.execute(f'SELECT id FROM {view} WHERE source_id=?', (source,)).fetchone()
        return (row[0], None) if row else (None, 'no_current_input')
    if has_current_fit(db):
        row = db.execute(
            '''SELECT a.id,a.label_id,a.sport_type FROM live_fit_current h
               JOIN live_fit_acquisitions a ON a.source_record_id=h.source_id AND a.sha256=h.sha256
               WHERE h.source_id=?''', (source,),
        ).fetchone()
    else:
        row = db.execute(
            '''SELECT id,label_id,sport_type FROM live_fit_acquisitions
               WHERE source_record_id=? ORDER BY id DESC LIMIT 1''', (source,),
        ).fetchone()
    if row is None:
        return None, 'no_current_input'
    if schema12:
        blocked = db.execute("SELECT 1 FROM coros_fit_jobs WHERE source_id=? AND state='blocked'",
                             (source,)).fetchone()
        try:
            sport = int(row[2])
            if (blocked or str(sport) != row[2] or not -(2**63) <= sport < 2**63
                    or checked_source(db, {'labelId': row[1], 'sportType': sport},
                                      include_legacy=True) != source):
                return row[0], 'unverified_fit'
        except (_Unresolved, ValueError, TypeError):
            return row[0], 'unverified_fit'
    return row[0], None
