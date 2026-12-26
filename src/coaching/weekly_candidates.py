"""Read-only matching checks for dated sources with no canonical association."""

from . import match_service as matching
from .match_decisions import _canonical, _evidence_key, _rejection
from .match_freshness import is_current, pool_snapshot, source_work
from .match_output import _COLUMNS, _view

PAIR_LIMIT = 512
CONFIRMABLE = 'confirmable_pair'
MANUAL_ATTACH = 'manual_attach_candidate'
REJECTED = 'rejected_candidate'
INELIGIBLE = 'ineligible_candidate'
STALE = 'stale_candidate'
_REASON_ORDER = (CONFIRMABLE, MANUAL_ATTACH, REJECTED, INELIGIBLE, STALE)


def _input_from_projection(db, selected, item):
    """Reload only the verified selected payload, after charging its actual byte size."""
    if item.start is None or item.observations is None:
        return None
    if item.normalized_id is None:
        # Do not assign matching fingerprints to unverified fallback evidence. The
        # selected summary fingerprint is not the matching service's summary hash.
        if item.summary_acquisition_id is None or item.selected_input_id is not None:
            return None
        table, row_id, limit = 'component_acquisitions', item.summary_acquisition_id, 4096
    else:
        table, row_id, limit = ('normalized_evidence_versions', item.normalized_id,
                                matching.MAX_EVIDENCE_BYTES)
    size = db.execute(f'SELECT length(CAST(evidence_json AS BLOB)) FROM {table} WHERE id=?',
                      (row_id,)).fetchone()
    if (size is None or type(size[0]) is not int or not 0 <= size[0] <= limit
            or not selected.budget.reserve_bytes(size[0])):
        return None
    if item.normalized_id is not None:
        row = db.execute('''SELECT id, rules_version, matching_fingerprint, evidence_json AS payload
                            FROM normalized_evidence_versions WHERE id=?''', (row_id,)).fetchone()
        return matching._detail(row, item.provider)
    row = db.execute('SELECT evidence_json FROM component_acquisitions WHERE id=?',
                     (row_id,)).fetchone()
    data = matching._summary_data(matching._object(row[0]), item.provider)
    return matching.Input(None, row_id, matching._digest(['projected-match-v1', data]), data)


def _pair_reason(db, selected, pair, pool, publication):
    records = tuple(matching._source(db, source) for source in pair)
    if any(record is None or record[0] not in matching._PROVIDERS for record in records):
        return STALE
    if records[0][0] == records[1][0]:
        return INELIGIBLE
    links = tuple(record[1] for record in records)
    if all(link is not None for link in links):
        return INELIGIBLE

    row = None
    if publication is not None and publication['active'] and publication['generation'] == pool[0]:
        row = db.execute(f'SELECT {_COLUMNS} FROM match_assessments WHERE id=?',
                         (publication['assessment_id'],)).fetchone()
        if row is not None:
            ordered = row['source_id'], row['candidate_id']
            if tuple(sorted(ordered)) != pair:
                return STALE
            if ordered != pair:
                pair, links = ordered, links[::-1]

    projections = tuple(selected.project(source) for source in pair)
    if any(item.start is None for item in projections):
        return STALE
    if abs(projections[0].start - projections[1].start) > matching.WINDOW_SECONDS:
        return STALE
    inputs = tuple(_input_from_projection(db, selected, item) for item in projections)
    if any(item is None for item in inputs):
        return STALE
    key = _evidence_key(pair, [item.fingerprint for item in inputs])
    rejection = _rejection(db, pair, key)
    if rejection is not None and rejection['evidence_key'] == key:
        return REJECTED
    current = matching.compare(inputs[0].data, inputs[1].data, links)
    if current['eligibility'] != 'eligible' or current['contradictions']:
        return INELIGIBLE
    if row is None:
        return STALE
    work = [source_work(db, source) for source in pair]
    if not is_current(row, publication['generation'], pool, links, inputs, work, row['payload']):
        return STALE
    saved = matching._object(row['payload'])
    if saved.get('eligibility') != 'eligible' or saved.get('contradictions') != []:
        return INELIGIBLE
    try:
        _view(row, details=True)
        if any(not _canonical(db, link)['active'] for link in links if link is not None):
            return INELIGIBLE
    except matching.MatchError:
        return INELIGIBLE
    return MANUAL_ATTACH if any(link is not None for link in links) else CONFIRMABLE


class CandidateSearch:
    def __init__(self, db, selected):
        self.db = db
        self.selected = selected
        self.pool = pool_snapshot(db)
        self.cache = {}

    def _reason(self, pair, publication):
        if pair not in self.cache:
            if len(self.cache) >= PAIR_LIMIT:
                return 'match_projection_cap'
            self.cache[pair] = _pair_reason(self.db, self.selected, pair, self.pool, publication)
        return self.cache[pair]

    def classify(self, source_id, provider, start):
        nearby = self.selected.nearby(matching._PROVIDERS[provider], start,
                                      matching.WINDOW_SECONDS, limit=matching.MAX_CANDIDATES)
        indexed, capped = matching._pool(
            self.db, source_id, provider, start, None, matching.MAX_CANDIDATES,
            selected_start=lambda candidate: self.selected.project(candidate).start,
        )
        candidates = tuple(dict.fromkeys((*nearby.source_ids, *indexed)))
        if not candidates:
            if nearby.complete and not capped:
                return dict(status='counted', reason='no_nearby_counterpart_in_saved_library')
            return dict(status='search_unavailable',
                        reason=nearby.reason or 'incomplete_candidate_search')
        reasons = set()
        for candidate in candidates:
            pair = tuple(sorted((source_id, candidate)))
            publication = self.db.execute('''SELECT assessment_id, active, generation
                FROM match_current_pairs WHERE pair_low=? AND pair_high=?''', pair).fetchone()
            reasons.add(self._reason(pair, publication))
        return dict(status='possible_match', reason=next(
            (reason for reason in _REASON_ORDER if reason in reasons), 'match_projection_cap'))

    def confirmable_count(self, scope, *, capped=False):
        if capped:
            return None, 'dated_unlinked_budget'
        if not scope:
            return 0, None
        if self.pool[1]:
            return None, 'matching_pending'
        rows = self.db.execute('''SELECT pair_low, pair_high, assessment_id, active, generation
                                  FROM match_current_pairs ORDER BY pair_low,pair_high LIMIT ?''',
                               (PAIR_LIMIT + 1,)).fetchall()
        if len(rows) > PAIR_LIMIT:
            return None, 'match_projection_cap'
        count = 0
        for row in rows:
            pair = row['pair_low'], row['pair_high']
            if not row['active'] or scope.isdisjoint(pair):
                continue
            if row['generation'] != self.pool[0]:
                return None, 'stale_matching'
            reason = self._reason(pair, row)
            if reason in ('match_projection_cap', STALE):
                return None, reason
            count += reason in (CONFIRMABLE, MANUAL_ATTACH)
        return count, None
