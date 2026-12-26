"""Shared currentness checks for published match assessments."""

from . import match_service as matching
from .match_work_schema import generation


def pool_snapshot(db):
    pending = db.execute("SELECT 1 FROM match_work WHERE evidence_state='pending' "
                         "AND state<>'exhausted' LIMIT 1").fetchone() is not None
    return generation(db), pending


def source_work(db, source):
    row = db.execute('SELECT state,evidence_state,reason FROM match_work WHERE source_id=?',
                     (source,)).fetchone()
    return tuple(row) if row else ('untracked', None, None)


def is_current(row, publication_generation, pool, links, inputs, work, payload):
    generation_now, pending = pool
    if (pending or publication_generation != generation_now
            or row['rules_version'] != matching.RULES_VERSION
            or any(state not in ('complete', 'untracked') for state, _, _ in work)):
        return False
    for side, item in zip(('source', 'candidate'), inputs, strict=True):
        refs = row[f'{side}_normalized_id'], row[f'{side}_summary_id'], row[f'{side}_fingerprint']
        if item.refs() != refs:
            return False
    result = matching._object(payload)
    return (result.get('canonical_ids') == list(links)
            and result.get('identity_input_digests') == [item.identity_input_digest
                                                         for item in inputs])
