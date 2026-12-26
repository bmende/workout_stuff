"""Bounded, allowlisted views of historical match assessments."""

from math import isfinite

from . import match_service as matching
from .live_fit import _namespace
from .match_activity import activity_context
from .match_decisions import decision_status
from .match_rules import TRACE_BASES, TRACE_EXCLUSIONS, TRACE_STATUSES
from .match_service import _SPORTS, _SUBTYPES, MAX_LIST, MatchError, _id, _object
from .match_work_schema import generation

_RESIDUALS = ("utc_start_s", "utc_end_s", "elapsed_s", "timer_or_moving_s", "total_distance_m")
_SERIES = ("distance_progression", "heart_rate")
_CODES = {
    "unknown_sport", "unknown_subtype", "different_sports", "different_sport_subtypes",
    "conflicting_strava_sport",
    "different_canonical_groups", "close_utc_start", "timer_and_moving_time_differ_in_meaning",
    "large_timer_vs_moving_residual", "summary_only_provisional", "close_utc_bounds",
    *(f"{prefix}_{key}" for prefix in ("large", "moderate", "missing") for key in _RESIDUALS),
    *(f"{prefix}_{key}" for prefix in ("close", "conflicting") for key in _SERIES),
    *(f"insufficient_{key}_coverage" for key in _SERIES),
    *(f"{side}_{code}" for side in ("source", "candidate") for code in (
        "no_normalized_evidence", "normalized_evidence_unusable", "no_projected_metadata",
        "fit_timer_duration_conflict", "strava_moving_time_conflict", "recorded_state_unusable")),
}
_METADATA_RESIDUAL_CODES = {f'{prefix}_{key}_residual'
                            for prefix in ('large', 'moderate') for key in _RESIDUALS}
_COLUMNS = """id, source_id, candidate_id, source_normalized_id, candidate_normalized_id,
              source_summary_id, candidate_summary_id, rules_version,
              source_fingerprint, candidate_fingerprint,
              CASE WHEN length(CAST(result_json AS BLOB)) <= 8192 THEN result_json END AS payload"""


def _safe_number(n):
    return n if type(n) in (int, float) and -1e20 <= n <= 1e20 and isfinite(n) else None


def _view(row, details=False):
    version = row["rules_version"]
    result = _object(row["payload"])
    view = dict(historical=True, rules_version=version if version in (
        "local-match-v1", "local-match-v2", matching.RULES_VERSION) else None)
    for key in ("id", "source_id", "candidate_id", "source_normalized_id",
                "candidate_normalized_id", "source_summary_id", "candidate_summary_id"):
        view[key] = row[key] if _id(row[key]) else None
    for key, allowed in (
        ("eligibility", ("eligible", "ineligible", "already_resolved")),
        ("confidence", ("low", "medium", "high")),
        ("ambiguity", ("none_detected", "not_fully_assessed", "multiple_plausible")),
    ):
        if result.get(key) not in allowed:
            raise MatchError("Invalid stored assessment")
        view[key] = result[key]
    for key in ("provisional", "candidate_cap_reached", "unassessed_competitors"):
        if type(result.get(key)) is not bool:
            raise MatchError("Invalid stored assessment")
        view[key] = result[key]
    if not details:
        return view
    links = result.get("canonical_ids")
    view["canonical_ids"] = [x if _id(x) else None for x in links] if (
        isinstance(links, list) and len(links) == 2) else None
    for key in ("plausible_count", "candidate_limit", "start_window_s"):
        view[key] = _safe_number(result.get(key))
    for key, allowed in (("sports", _SPORTS), ("subtypes", _SUBTYPES)):
        values = result.get(key)
        view[key] = values if (isinstance(values, list) and len(values) == 2
                               and all(v in allowed for v in values)) else None
    residuals = result.get("residuals")
    view["residuals"] = {key: _safe_number(residuals.get(key)) for key in _RESIDUALS} if (
        isinstance(residuals, dict)) else {}
    view["coverage"] = {}
    coverage = result.get("coverage")
    if isinstance(coverage, dict):
        for label in _SERIES:
            metric = coverage.get(label)
            if isinstance(metric, dict):
                view["coverage"][label] = {
                    **{key: _safe_number(metric.get(key)) for key in (
                        "bins", "compared_seconds", "denominator_seconds", "coverage_fraction",
                        "median_abs_residual", "p75_abs_residual")},
                    "sufficient": metric.get("sufficient") is True,
                    "residual_unit": "bpm" if label == "heart_rate" else "m/s",
                }
                if version != "local-match-v1":
                    basis, status = metric.get("basis"), metric.get("status")
                    exclusions = metric.get("exclusions")
                    view["coverage"][label].update(
                        basis=basis if basis in TRACE_BASES else None,
                        performed=metric.get("performed") is True,
                        status=status if status in TRACE_STATUSES else None,
                        exclusions={key: _safe_number(exclusions.get(key))
                                    for key in TRACE_EXCLUSIONS}
                        if isinstance(exclusions, dict) else {},
                    )
    codes = _CODES if version == "local-match-v1" else _CODES | _METADATA_RESIDUAL_CODES
    for key in ("limitations", "contradictions", "support"):
        values = result.get(key)
        view[key] = [v for v in values if isinstance(v, str) and v in codes] if (
            isinstance(values, list)) else []
    return view


def text_context(db, row, activities=None):
    """Read local provider labels and text-only reasons in the assessment snapshot."""
    providers = []
    for key in ('source_id', 'candidate_id'):
        record = matching._source(db, row[key])
        providers.append(record[0] if record and record[0] in ('strava', 'coros') else None)
    context = {'providers': providers, **_text_reasons(row)}
    if activities is not None:
        context['activities'] = activities(row, providers)
    return context


def _text_reasons(row):
    # Legacy JSON filtering omits the suffix used by these stored reasons.
    if row['rules_version'] != 'local-match-v1':
        return {}
    result = _object(row['payload'])
    known = _METADATA_RESIDUAL_CODES
    return {f'text_{group}': [code for code in result[group]
                             if isinstance(code, str) and code in known]
            for group in ('limitations', 'contradictions') if isinstance(result.get(group), list)}


def show(store, assessment_id, *, text_details=False):
    if not _id(assessment_id):
        raise MatchError("Invalid local assessment ID")
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute("BEGIN")
        row = db.execute(f"SELECT {_COLUMNS} FROM match_assessments WHERE id=?",
                         (assessment_id,)).fetchone()
        if row is None:
            raise MatchError("Local assessment not found")
        context = text_context(db, row, activity_context(db)) if text_details else {}
        return dict(**_view(row, details=True), decision=decision_status(db, row), **context)


def listing(store, *, limit=20, before=None, source=None, text_details=False):
    if (type(limit) is not int or not 1 <= limit <= MAX_LIST
            or any(n is not None and not _id(n) for n in (before, source))):
        raise MatchError("Invalid assessment list bounds")
    where, args = [], []
    if before is not None:
        where.append("id<?")
        args.append(before)
    if source is not None:
        where.append("source_id=?")
        args.append(source)
    predicate = "WHERE " + " AND ".join(where) if where else ""
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute("BEGIN")
        rows = db.execute(f"SELECT {_COLUMNS} FROM match_assessments {predicate} "
                          "ORDER BY id DESC LIMIT ?", (*args, limit + 1)).fetchall()
        cache = {}
        activities = activity_context(db) if text_details else None
        return dict(assessments=[dict(**_view(row, details=text_details),
                                      decision=decision_status(db, row, cache),
                                      **(text_context(db, row, activities) if text_details else {}))
                                 for row in rows[:limit]],
                    next_before=rows[limit - 1]["id"] if len(rows) > limit else None)


def current_listing(store, *, limit=20, before=None, source=None, text_details=False,
                    include_resolved=False):
    if (type(limit) is not int or not 1 <= limit <= MAX_LIST
            or any(n is not None and not _id(n) for n in (before, source))):
        raise MatchError('Invalid assessment list bounds')
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute('BEGIN')
        if not matching.enabled(db):
            return {'assessments': [], 'next_before': None, 'status': 'migration_required'}
        predicates, args = [], []
        if before is not None:
            predicates.append('p.assessment_id<?')
            args.append(before)
        if source is not None:
            predicates.append('(p.pair_low=? OR p.pair_high=?)')
            args.extend((source, source))
        if not include_resolved:
            predicates.append('''NOT EXISTS (
                SELECT 1 FROM source_links left_link
                JOIN source_links right_link ON right_link.activity_id=left_link.activity_id
                WHERE left_link.source_record_id=p.pair_low
                  AND right_link.source_record_id=p.pair_high
            )''')
        clause = 'WHERE ' + ' AND '.join(predicates) if predicates else ''
        revision = generation(db)
        pending = db.execute("SELECT 1 FROM match_work WHERE evidence_state='pending' "
                             "AND state<>'exhausted' LIMIT 1").fetchone() is not None
        rows = db.execute(f'''SELECT {_COLUMNS},p.generation,p.active FROM match_current_pairs p
                            JOIN match_assessments a ON a.id=p.assessment_id {clause}
                            ORDER BY p.assessment_id DESC LIMIT ?''', (*args, limit + 1)).fetchall()
        cache = {}
        activities = activity_context(db) if text_details else None
        items = []
        for row in rows[:limit]:
            decision = decision_status(db, row, cache)
            evidence = []
            current = (not pending and row['rules_version'] == matching.RULES_VERSION
                       and row['generation'] == revision)
            links = []
            for side in ('source', 'candidate'):
                local_id = row[f'{side}_id']
                link, item = cache[local_id]
                links.append(link)
                work = db.execute('SELECT state,evidence_state,reason FROM match_work '
                                  'WHERE source_id=?', (local_id,)).fetchone()
                state, reason, processing_reason = work if work else ('untracked', None, None)
                current &= item.refs() == (row[f'{side}_normalized_id'], row[f'{side}_summary_id'],
                                           row[f'{side}_fingerprint'])
                if state not in ('complete', 'untracked'):
                    current = False
                usable_detail = item.data.get('trusted_bounds') is True
                if not usable_detail and 'normalized_evidence_unusable' in item.limitations:
                    status = 'normalized_evidence_unusable'
                elif reason and reason != 'detailed':
                    status = reason
                else:
                    status = 'detailed' if usable_detail else 'no_current_input'
                evidence.append(dict(source_id=local_id, processing=state, status=status,
                                     processing_reason=processing_reason))
            payload = _object(row['payload'])
            current &= payload.get('canonical_ids') == links
            current &= payload.get('identity_input_digests') == [
                cache[row[f'{side}_id']][1].identity_input_digest
                for side in ('source', 'candidate')
            ]
            view = _view(row, details=text_details)
            if text_details:
                view.update(text_context(db, row, activities))
            active = bool(row['active'])
            view['historical'] = not (current and active)
            if (not current or not active) and decision['status'] in (
                'undecided', 'reopened_evidence_changed',
            ):
                decision['status'] = 'reassessment_required' if not current else 'withdrawn'
            status = ('current' if active else 'withdrawn') if current else 'stale'
            items.append(dict(**view, decision=decision, evidence=evidence,
                              assessment_status=status))
        return dict(assessments=items,
                    next_before=rows[limit - 1]['id'] if len(rows) > limit else None)
