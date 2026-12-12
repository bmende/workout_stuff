"""Bounded, allowlisted views of historical match assessments."""

from math import isfinite

from . import match_service as matching
from .live_fit import _namespace
from .match_decisions import decision_status
from .match_service import _SPORTS, _SUBTYPES, MAX_LIST, MatchError, _id, _object

_RESIDUALS = ("utc_start_s", "utc_end_s", "elapsed_s", "timer_or_moving_s", "total_distance_m")
_SERIES = ("distance_progression", "heart_rate")
_CODES = {
    "unknown_sport", "unknown_subtype", "different_sports", "different_sport_subtypes",
    "different_canonical_groups", "close_utc_start", "timer_and_moving_time_differ_in_meaning",
    "large_timer_vs_moving_residual", "summary_only_provisional",
    *(f"{prefix}_{key}" for prefix in ("large", "moderate", "missing") for key in _RESIDUALS),
    *(f"{prefix}_{key}" for prefix in ("close", "conflicting") for key in _SERIES),
    *(f"insufficient_{key}_coverage" for key in _SERIES),
    *(f"{side}_{code}" for side in ("source", "candidate") for code in (
        "no_normalized_evidence", "normalized_evidence_unusable", "no_projected_metadata")),
}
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
        "local-match-v1", matching.RULES_VERSION) else None)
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
    for key in ("limitations", "contradictions", "support"):
        values = result.get(key)
        view[key] = [v for v in values if isinstance(v, str) and v in _CODES] if (
            isinstance(values, list)) else []
    return view


def show(store, assessment_id):
    if not _id(assessment_id):
        raise MatchError("Invalid local assessment ID")
    with _namespace(store, store.path.parent) as namespace, namespace.connection() as db:
        db.execute("BEGIN")
        row = db.execute(f"SELECT {_COLUMNS} FROM match_assessments WHERE id=?",
                         (assessment_id,)).fetchone()
        if row is None:
            raise MatchError("Local assessment not found")
        return dict(**_view(row, details=True), decision=decision_status(db, row))


def listing(store, *, limit=20, before=None, source=None):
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
        return dict(assessments=[dict(**_view(row), decision=decision_status(db, row, cache))
                                 for row in rows[:limit]],
                    next_before=rows[limit - 1]["id"] if len(rows) > limit else None)
