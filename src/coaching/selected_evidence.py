"""Bounded, read-only selected evidence for local start and duration comparisons."""

import json
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import UTC, datetime
from math import isfinite
from types import MappingProxyType

from .acquisition_storage import EVIDENCE_SCHEMA_VERSION, _sha256, json_text, normalize_evidence
from .match_decisions import _class
from .match_heads import enabled, head
from .match_service import MAX_EVIDENCE_BYTES, NORMALIZATION_RULES, _detail, _id, _summary_data
from .normalized_evidence import _utc
from .strava_snapshots import MAX_JSON_BYTES, metadata_bindings

MAX_SOURCE_ROWS = 50_000
MAX_SELECTED_SOURCES = 2_000
MAX_SELECTED_BYTES = 64 * 1024 * 1024
_BUDGET_EXHAUSTED = 'selected_evidence_budget_exhausted'
_PROVIDERS = ('strava', 'coros')
TIMING_LIMITATIONS = {
    'fit_compatibility_native_fields_only', 'fit_timer_duration_conflict',
    'fit_timer_unobserved', 'strava_moving_time_conflict', 'no_observed_active_time',
}


def _iso(timestamp):
    if timestamp is not None:
        try:
            return datetime.fromtimestamp(timestamp, UTC).isoformat()
        except (ValueError, OverflowError, OSError):
            pass
    return None


def observations(data):
    """Allowlisted scalar observations; never retain sample arrays."""
    duration = data['timer_or_moving_s']
    kind = data['state_kind']
    return dict(sport=data['sport'], sport_class=_class(data),
                started_at_utc=_iso(data['start']), distance_m=data['distance_m'],
                ended_at_utc=_iso(data['end']), elapsed_seconds=data['elapsed_s'],
                moving_seconds=duration if kind == 'moving' else None,
                timer_seconds=duration if kind == 'timer' else None,
                projected_timer_seconds=duration if kind is None else None)


def projected_summary(row):
    payload = row['payload']
    version = row['evidence_schema_version']
    if version != EVIDENCE_SCHEMA_VERSION or not isinstance(payload, str):
        return None
    try:
        if _sha256(f'matching-evidence-v{version}:{payload}') == row['matching_fingerprint']:
            return normalize_evidence(json.loads(payload))
    except (ValueError, TypeError, OverflowError, RecursionError):
        pass
    return None


@dataclass(frozen=True)
class SelectedProjection:
    source_id: int
    provider: str | None = None
    start: float | None = None
    observations: MappingProxyType | None = None
    limitations: tuple[str, ...] = ()
    normalized_id: int | None = None
    summary_acquisition_id: int | None = None
    matching_fingerprint: str | None = None
    selected_input_id: int | None = None

    @property
    def review(self):
        """Scalar duration observations, as in activity review (or None)."""
        return None if self.observations is None else dict(self.observations)


@dataclass(frozen=True)
class Nearby:
    source_ids: tuple[int, ...]
    complete: bool
    reason: str | None = None
    capped: bool = False


@dataclass
class EvidenceBudget:
    """One budget per read snapshot, shared by both providers."""
    source_rows: int = 0
    selected_sources: int = 0
    selected_bytes: int = 0
    max_source_rows: int = field(default_factory=lambda: MAX_SOURCE_ROWS)
    max_selected_sources: int = field(default_factory=lambda: MAX_SELECTED_SOURCES)
    max_selected_bytes: int = field(default_factory=lambda: MAX_SELECTED_BYTES)

    def reserve_bytes(self, size):
        if size > self.max_selected_bytes - self.selected_bytes:
            return False
        self.selected_bytes += size
        return True


class _BudgetExhausted(Exception):
    pass


class SelectedEvidence:
    """Use on one transaction with sqlite3.Row results; discard after it ends.

    `nearby` searches all provider sources, whether linked or not. Check known hits
    before completeness: any hit may overlap, and unknown starts can overlap anywhere.
    """

    def __init__(self, db, *, budget=None, admission_open=None):
        self.db = db
        self._admission_open = admission_open or (lambda: True)
        self.budget = budget if budget is not None else EvidenceBudget()
        self._schema12 = enabled(db)
        self._cache = {}
        self._indexes = {}

    def _payload(self, row, table, column, per_row_limit):
        """The metadata query measures bytes in SQL; no payload crosses the boundary early."""
        size = row['payload_bytes']
        if type(size) is not int or not 0 <= size <= per_row_limit:
            return None
        if not self.budget.reserve_bytes(size):
            raise _BudgetExhausted
        # The enclosing read transaction holds the row stable after preflight.
        return self.db.execute(
            f'SELECT {column} FROM {table} WHERE id=?', (row['id'],),
        ).fetchone()[0]

    def _normalized(self, source, provider):
        ref, reason = head(self.db, source, provider, schema12=self._schema12)
        if reason is not None or not _id(ref):
            return ref, None, reason or 'invalid_selected_input'
        if self._schema12:
            work = self.db.execute(
                'SELECT input_id,evidence_state FROM match_work WHERE source_id=?', (source,),
            ).fetchone()
            if work is not None and work[0] == ref and work[1] not in ('pending', 'detailed'):
                return ref, None, 'normalized_input_unavailable'
        key = 'strava_snapshot_id' if provider == 'strava' else 'coros_fit_acquisition_id'
        row = self.db.execute(
            f'''SELECT id, rules_version, matching_fingerprint,
                       length(CAST(evidence_json AS BLOB)) AS payload_bytes
                FROM normalized_evidence_versions WHERE source_id=? AND {key}=?
                ORDER BY id DESC LIMIT 1''', (source, ref),
        ).fetchone()
        if row is None:
            return ref, None, 'no_normalized_evidence'
        if row['rules_version'] != NORMALIZATION_RULES:
            return ref, None, 'normalized_rules_version_unsupported'
        payload = self._payload(
            row, 'normalized_evidence_versions', 'evidence_json', MAX_EVIDENCE_BYTES,
        )
        detail = _detail(dict(row, payload=payload), provider)
        if detail is None:
            return ref, None, 'normalized_evidence_unusable'
        evidence = json.loads(payload)
        codes = evidence.get('limitations')
        timing = (tuple(sorted({code for code in codes if isinstance(code, str)
                               and code in TIMING_LIMITATIONS})) if isinstance(codes, list) else ())
        start = _stamp(evidence['matching']['start_utc'])
        return ref, (detail.normalized, detail.fingerprint, observations(detail.data), timing,
                     start), None

    def _summary(self, source):
        row = self.db.execute(
            '''SELECT c.acquisition_id AS selected_id, a.id, a.evidence_schema_version,
                      a.matching_fingerprint, length(CAST(a.evidence_json AS BLOB)) AS payload_bytes
               FROM current_components c LEFT JOIN component_acquisitions a
                 ON a.id=c.acquisition_id AND a.source_record_id=c.source_record_id
                 AND a.component=c.component AND a.status='success'
               WHERE c.source_record_id=? AND c.component='summary' ''', (source,),
        ).fetchone()
        if row is None or row['id'] is None:
            return row, None
        payload = self._payload(row, 'component_acquisitions', 'evidence_json', 4096)
        return row, projected_summary(dict(row, payload=payload))

    def _strava_start(self, source, role, binding, external_id):
        if (binding['source_id'] != source or binding['component'] != role
                or binding['external_id'] != external_id or not _id(binding['anchor_generation'])):
            return None
        row = self.db.execute(
            '''SELECT id, raw_sha256, length(CAST(raw_json AS BLOB)) AS payload_bytes
               FROM component_acquisitions WHERE id=? AND source_record_id=?
                AND component=? AND status='success' ''', (binding['acquisition_id'], source, role),
        ).fetchone()
        if row is None:
            return None
        text = self._payload(row, 'component_acquisitions', 'raw_json', MAX_JSON_BYTES)
        try:
            if not isinstance(text, str) or _sha256(text) != row['raw_sha256']:
                return None
            raw = json.loads(text)
            if not isinstance(raw, dict) or not _id(raw.get('id')) or str(raw['id']) != external_id:
                return None
            stamp = _stamp(raw.get('start_date'))
            elapsed = raw.get('elapsed_time')
            elapsed_valid = elapsed is None or (type(elapsed) is int and 0 <= elapsed < 2**63)
            if (stamp is not None and elapsed_valid
                    and binding['anchor_json'] == json_text(
                        [external_id, stamp.isoformat(), elapsed])):
                return stamp
        except (ValueError, TypeError, RecursionError, OverflowError):
            pass
        return None

    def _project(self, source, provider, external_id):
        ref, detail, reason = self._normalized(source, provider)
        row, summary = self._summary(source)
        notes = [] if reason is None else [reason]
        obs = normalized_id = fingerprint = None
        summary_id = row['id'] if row is not None else None
        starts = []
        valid = True
        if detail is not None:
            normalized_id, fingerprint, obs, timing, normalized_start = detail
            notes.extend(timing)
            starts.append(normalized_start)
        elif ref is not None or reason != 'no_current_input':
            valid = False
        if row is not None:
            if summary is None:
                notes.append('projected_summary_unusable')
            if provider == 'coros' and (summary is None or 'started_at_utc' in summary):
                starts.append(None if summary is None else _stamp(summary['started_at_utc']))
            if obs is None and summary is not None:
                obs = observations(_summary_data(summary, provider))
                fingerprint = row['matching_fingerprint']
                if obs['projected_timer_seconds'] is not None:
                    notes.append('projected_timer_semantics_unverified')
        if provider == 'strava':
            summary_binding, detail_binding = metadata_bindings(self.db, source)
            if (summary_binding is None or summary_id != summary_binding['acquisition_id']):
                valid = False
            else:
                starts.append(self._strava_start(source, 'summary', summary_binding, external_id))
            if detail_binding is not None:
                starts.append(self._strava_start(source, 'detail', detail_binding, external_id))
        start = None
        if not valid or not starts or any(stamp is None for stamp in starts):
            notes.append('selected_start_unverifiable')
        elif len(set(starts)) != 1:
            notes.append('selected_start_conflict')
        else:
            start = starts[0].timestamp()
        return SelectedProjection(source, provider, start, MappingProxyType(obs) if obs else None,
                                  tuple(notes), normalized_id, summary_id, fingerprint, ref)

    def project(self, source_id):
        if not _id(source_id):
            raise ValueError('Expected a positive local source ID')
        if source_id in self._cache:
            return self._cache[source_id]
        if self.budget.selected_sources >= self.budget.max_selected_sources:
            return SelectedProjection(source_id, limitations=(_BUDGET_EXHAUSTED,))
        self.budget.selected_sources += 1
        row = self.db.execute(
            '''SELECT provider, CASE WHEN length(CAST(external_id AS BLOB)) <= 20
                                    THEN external_id END FROM source_records WHERE id=?''',
            (source_id,),
        ).fetchone()
        if row is None or row[0] not in _PROVIDERS:
            item = SelectedProjection(source_id, limitations=(
                'missing_source_record' if row is None else 'unsupported_provider',))
        else:
            try:
                item = self._project(source_id, *row)
            except _BudgetExhausted:
                item = SelectedProjection(source_id, row[0],
                                          limitations=(_BUDGET_EXHAUSTED,))
        self._cache[source_id] = item
        return item

    def _index(self, provider):
        if provider not in self._indexes:
            remaining = self.budget.max_source_rows - self.budget.source_rows
            # The (provider, external_id) unique index supplies a stable bounded scan.
            rows = self.db.execute(
                '''SELECT id FROM source_records WHERE provider=? ORDER BY external_id LIMIT ?''',
                (provider, remaining),
            ).fetchall()
            reason = None
            if len(rows) == remaining:
                if rows:
                    more = self.db.execute(
                        '''SELECT 1 FROM source_records WHERE provider=? AND
                           external_id > (SELECT external_id FROM source_records WHERE id=?)
                           LIMIT 1''', (provider, rows[-1][0]),
                    ).fetchone()
                else:
                    more = self.db.execute(
                        'SELECT 1 FROM source_records WHERE provider=? LIMIT 1', (provider,),
                    ).fetchone()
                if more is not None:
                    reason = 'inventory_cap'
            known = []
            for (source_id,) in rows:
                if not self._admission_open():
                    reason = 'time_budget'
                    break
                self.budget.source_rows += 1
                item = self.project(source_id) if _id(source_id) else None
                if item is not None and item.start is not None:
                    known.append((item.start, source_id))
                elif reason != 'inventory_cap':
                    if item is not None and _BUDGET_EXHAUSTED in item.limitations:
                        reason = _BUDGET_EXHAUSTED
                    elif reason is None:
                        reason = 'unplaceable_competitor'
            self._indexes[provider] = sorted(known), reason
        return self._indexes[provider]

    def nearby(self, provider, start, window_seconds, *, limit=None):
        if provider not in _PROVIDERS:
            raise ValueError('Unsupported local provider')
        if limit is not None and (type(limit) is not int or limit <= 0):
            raise ValueError('Invalid result limit')
        if start is None:
            return Nearby((), False, 'unplaceable_competitor')
        if (type(start) not in (int, float) or not -1e12 <= start <= 1e12
                or type(window_seconds) not in (int, float) or not 0 <= window_seconds <= 1e12
                or not isfinite(start)):
            raise ValueError('Invalid start or comparison window')
        known, reason = self._index(provider)
        left = bisect_left(known, (start - window_seconds, 0))
        right = bisect_right(known, (start + window_seconds, 2**63))
        capped = limit is not None and right - left > limit
        if capped:
            right = left + limit
        return Nearby(tuple(source for _, source in known[left:right]),
                      reason is None and not capped, reason, capped)


def _stamp(value):
    if not isinstance(value, str) or len(value) > 64:
        return None
    try:
        return _utc(value)
    except (ValueError, OverflowError):
        return None
