"""Terminal views of bounded local review results and sanitized activity titles."""

import re
from datetime import UTC, datetime
from math import isfinite
from zoneinfo import ZoneInfo

from .config import DEFAULT_TIMEZONE
from .match_decisions import valid_token
from .match_service import _id

_MISSING = "Unavailable"
_PROVIDERS = {"strava": "Strava", "coros": "COROS"}
_SPORTS = {
    "run": "Run",
    "running": "Running",
    "cycling": "Cycling",
    "outdoor_ride": "Outdoor ride",
    "virtual_ride": "Virtual ride",
    "ebike_ride": "E-bike ride",
}
_SUBTYPES = {"outdoor": "Outdoor", "indoor": "Indoor", "virtual": "Virtual", "ebike": "E-bike"}
_CONFIDENCE = {"low": "Low", "medium": "Medium", "high": "High"}
_DECISIONS = {
    "undecided": "Awaiting review",
    "reopened_evidence_changed": "Reopened: evidence changed",
    "rejected": "Rejected",
    "reassessment_required": "Needs reassessment",
    "withdrawn": "Withdrawn",
    "already_resolved": "Already linked",
    "different_canonical_groups": "Separate activities",
    "eligible": "Eligible",
    "ineligible": "Not eligible",
}
_AMBIGUITY = {
    "none_detected": "None detected",
    "multiple_plausible": "Multiple plausible candidates",
    "not_fully_assessed": "Not fully assessed",
}
_DELTAS = {
    "utc_start_s": ("Start time", "s"),
    "utc_end_s": ("End time", "s"),
    "elapsed_s": ("Elapsed time", "s"),
    "timer_or_moving_s": ("Timer / moving time", "s"),
    "total_distance_m": ("Distance", "m"),
}
_SERIES = {
    "distance_progression": ("Distance progression", "m/s"),
    "heart_rate": ("Heart rate", "bpm"),
}
_REASONS = {
    "unknown_sport": "Sport could not be determined",
    "unknown_subtype": "Sport subtype could not be determined",
    "different_sports": "Sports disagree",
    "conflicting_strava_sport": "Strava summary and detail disagree on sport or subtype",
    "different_sport_subtypes": "Sport subtypes disagree",
    "different_canonical_groups": "Sources belong to separate canonical activities",
    "close_utc_start": "Start times are close",
    "close_utc_bounds": "Trustworthy start and end times are both close",
    "recorded_state_unusable": "Retained state intervals could not be used",
    "timer_and_moving_time_differ_in_meaning": "Timer and moving durations have different meanings",
    "large_timer_vs_moving_residual": "Large gap between unlike timer and moving durations",
    "summary_only_provisional": "Detailed series coverage is too limited to decide from it",
    "missing_source_record": "Local source record is missing",
    "unsupported_provider": "Provider is not supported",
    "unsupported_or_missing_source": "Local source is missing or unsupported",
    "no_current_input": "No current detailed input",
    "unverified_fit": "Current FIT identity could not be verified",
    "invalid_selected_input": "Selected input could not be verified",
    "invalid_current_input": "Current input could not be verified",
    "no_normalized_evidence": "No normalized evidence for this input",
    "normalized_evidence_unusable": "Normalized evidence could not be used",
    "normalized_rules_version_unsupported": "Normalization version is unsupported",
    "no_projected_summary": "No retained summary to use",
    "projected_summary_unusable": "Retained summary could not be verified",
    "no_projected_measurements": "Retained summary has no usable measurements",
    "projected_timer_semantics_unverified": "Meaning of the projected timer value is unverified",
    "legacy_summary_not_current": "Legacy summary; not necessarily current",
    "current_fit_unavailable": "Current FIT could not be read and verified",
    "current_strava_snapshot_unavailable": "Current Strava snapshot could not be verified",
    "fit_compatibility_fields_excluded": "FIT compatibility decoding excluded affected fields",
    "fit_compatibility_native_fields_only": "FIT compatibility uses verified native fields",
    "fit_timer_duration_conflict": "FIT timer duration disagrees with observed timer state",
    "fit_timer_unobserved": "No FIT timer transitions observed",
    "strava_moving_time_conflict": "Reported and observed Strava moving time disagree",
    "no_observed_active_time": "No observed active time",
    "ambiguous_fit_timer_event": "Some FIT timer events were ambiguous",
    "unplaced_fit_timer_event": "Some FIT timer events could not be placed in time",
    "timestamp_gaps_or_nonmonotonic": "Some record times have gaps or go backward",
    "missing_or_invalid_record_timestamps": "Some record times are missing or invalid",
    "unknown_fit_timer_state_excluded": "Intervals with unknown timer state were excluded",
    "strava_sample_alignment_is_heuristic": "Stream metadata does not prove sample alignment",
    "strava_samples_not_time_weighted": "Sample statistics are not time weighted",
    "strava_laps_not_reviewed": "Strava laps are not reviewed",
    "missing_or_invalid_lap_start_time": "Lap start is missing or invalid",
    "invalid_lap_end_timestamp": "Lap end time is invalid",
    "missing_end_and_no_valid_lap_elapsed_time": "No usable lap end or lap elapsed time",
    "lap_end_not_after_start": "Lap end is not after the start",
    "overlapping_lap_windows": "Lap overlaps another lap",
    "no_active_time_in_eligible_record_intervals": "No active time in usable record intervals",
    "no_eligible_record_intervals_in_lap": "No usable record intervals in this lap",
    "no_valid_samples_in_active_intervals": "No valid samples in active lap intervals",
}
for _key, (_name, _) in _DELTAS.items():
    _REASONS[f"missing_{_key}"] = f"{_name} missing on one or both sides"
    for _level, _label in (("moderate", "Moderate"), ("large", "Large")):
        for _suffix in ("", "_residual"):
            _REASONS[f"{_level}_{_key}{_suffix}"] = f"{_label} difference in {_name.lower()}"
for _key, (_name, _) in _SERIES.items():
    _REASONS[f"close_{_key}"] = f"{_name} agrees in compared samples"
    _REASONS[f"conflicting_{_key}"] = f"{_name} disagrees in compared samples"
    _REASONS[f"insufficient_{_key}_coverage"] = f"Not enough overlapping {_name.lower()} data"
for _side in ("source", "candidate"):
    for _code, _label in (
        ("no_normalized_evidence", "has no normalized evidence"),
        ("normalized_evidence_unusable", "has unusable normalized evidence"),
        ("no_projected_metadata", "has no usable summary measurements"),
        ("fit_timer_duration_conflict", "FIT timer total disagrees with recorded timer state"),
        ("strava_moving_time_conflict", "Strava moving total disagrees with recorded moving state"),
        ("recorded_state_unusable", "has unusable retained state intervals"),
    ):
        _REASONS[f"{_side}_{_code}"] = f"{_side.title()} {_label}"

_STREAM_STATUS = {
    "available": "Available",
    "missing_stream": "Missing stream",
    "invalid_stream_metadata": "Invalid stream metadata",
    "invalid_time_stream": "Invalid time stream",
    "unaligned_or_downsampled_stream": "Incompatible or downsampled stream",
    "no_valid_samples": "No valid samples",
}
_FIELDS = {
    "sport": ("Sport", ""),
    "sport_class": ("Sport class", ""),
    "started_at_utc": ("Start (UTC)", ""),
    "ended_at_utc": ("End (UTC)", ""),
    "distance_m": ("Distance", "m"),
    "elapsed_seconds": ("Elapsed time", "s"),
    "moving_seconds": ("Moving time", "s"),
    "timer_seconds": ("FIT timer time", "s"),
    "projected_timer_seconds": ("Projected timer (unverified meaning)", "s"),
}
_METRICS = {
    "heart_rate": ("Heart rate", "bpm"),
    "power": ("Power", "W"),
    "cadence": ("Cadence", "rpm"),
    "speed": ("Speed", "m/s"),
    "elevation": ("Elevation", "m"),
}


def _label(value, choices, fallback=_MISSING):
    return choices.get(value, fallback) if isinstance(value, str) else fallback


def _number(value, unit="", *, signed=False):
    if type(value) not in (int, float) or not -1e20 <= value <= 1e20 or not isfinite(value):
        return _MISSING
    if type(value) is int:
        shown = f"{value:+,}" if signed else f"{value:,}"
    else:
        # Keep the exact stored float visible, especially in confirmation previews.
        # Fixed decimal rounding can hide small nonzero values or change proposed values.
        shown = str(int(value)) if value.is_integer() else repr(value)
        if signed and value >= 0:
            shown = '+' + shown
    return f"{shown} {unit}" if unit else shown


def _local(value):
    return f"#{value}" if _id(value) else _MISSING


def _source(value, provider=None):
    return f"{_label(provider, _PROVIDERS, 'Source')} {_local(value)}" if _id(value) else _MISSING


def _time(value):
    if isinstance(value, str) and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9:.,+Z-]{5,32}", value
    ):
        try:
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is not None:
                return parsed.astimezone(UTC).isoformat(sep=" ").replace("+00:00", " UTC")
        except (ValueError, OverflowError):
            pass
    return _MISSING


def _value(key, value):
    if key in ("started_at_utc", "ended_at_utc"):
        return _time(value)
    if key in ("sport", "sport_class"):
        return _label(value, _SPORTS)
    return _number(value, _FIELDS[key][1])


def _table(headers, rows):
    lines = [headers, *rows]
    widths = [max(map(len, column)) for column in zip(*lines, strict=True)]

    def line(values):
        return "  ".join(
            cell.ljust(width) for cell, width in zip(values, widths, strict=True)
        ).rstrip()

    return [line(headers), line(["-" * width for width in widths]), *(line(row) for row in rows)]


def _reasons(codes):
    return list(dict.fromkeys(_label(code, _REASONS, "Unrecognized reason") for code in codes))


def _match_reasons(match, group):
    return _reasons([*match.get(group, []), *match.get(f"text_{group}", [])])


def _pair(match):
    providers = match.get("providers", [None, None])
    return (
        _source(match.get("source_id"), providers[0]),
        _source(match.get("candidate_id"), providers[1]),
    )


def _delta(match, key):
    return _number(match.get("residuals", {}).get(key), _DELTAS[key][1], signed=True)


def _activity_times(activity, timezone):
    def local(key):
        value = activity.get(key)
        if value is None:
            return _MISSING
        try:
            return datetime.fromisoformat(value).astimezone(timezone).isoformat(sep=' ')
        except (OverflowError, ValueError):
            return _MISSING

    start, end = local('start_utc'), local('end_utc')
    if end != _MISSING and activity.get('end_derived'):
        end += ' (derived)'
    return start, end


def match_list_text(result, *, history=False, timezone=None):
    lines = ["Match assessment history" if history else "Current match assessments"]
    if result.get("status") == "migration_required":
        return "\n".join(
            [*lines, "Local matching requires migration. Run coaching init separately."]
        )
    if not result["assessments"]:
        return "\n".join([*lines, "No match assessments found."])
    timezone = timezone or ZoneInfo(DEFAULT_TIMEZONE)
    lines.append(f"Activity times: {timezone.key} (UTC offsets shown)")
    rows = []
    for match in result["assessments"]:
        status = _label(match["decision"]["status"], _DECISIONS)
        confidence = _label(match["confidence"], _CONFIDENCE)
        if match["provisional"]:
            confidence += " (prov.)"
        for index, (role, source, activity) in enumerate(zip(
            ("Source", "Candidate"), _pair(match), match["activities"], strict=True
        )):
            start, end = _activity_times(activity, timezone)
            rows.append((
                _local(match['id']) if index == 0 else '',
                confidence if index == 0 else '',
                status if index == 0 else '',
                role, source, activity.get('title') or _MISSING, start, end,
                _delta(match, 'utc_start_s') if index == 0 else '',
                _delta(match, 'elapsed_s') if index == 0 else '',
                _delta(match, 'total_distance_m') if index == 0 else '',
                str(len(_match_reasons(match, 'contradictions'))) if index == 0 else '',
            ))
    lines += _table(
        ('Match ID', 'Confidence', 'Decision', 'Role', 'Local source', 'Activity name',
         'Start', 'End', 'Start diff.', 'Elapsed diff.', 'Distance diff.', 'Conflicts'),
        rows,
    )
    lines += [
        "",
        "Differences are candidate minus source; unavailable means no comparable value.",
        "Prov. = provisional. Inspect a pair: coaching matches show ASSESSMENT_ID",
    ]
    if _id(result.get("next_before")):
        lines.append(f"Next page: repeat with --before {result['next_before']}.")
    return "\n".join(lines)


def _match_lines(match, *, timezone=None):
    lines = [f"Assessment {_local(match['id'])}"]
    links = match.get("canonical_ids")
    activity_labels = [_MISSING, _MISSING] if links is None else [
        _local(link) if link is not None else "Not linked" for link in links
    ]
    if timezone is not None:
        lines += _activity_lines(match, timezone, activity_labels)
    else:
        sports = match.get("sports") or [None, None]
        subtypes = match.get("subtypes") or [None, None]
        lines += _table(
            ("Pair role", "Local source", "Sport", "Subtype", "Activity at assessment"),
            [
                (role, source, _label(sport, _SPORTS), _label(subtype, _SUBTYPES), activity)
                for role, source, sport, subtype, activity in zip(
                    ("Source", "Candidate"), _pair(match), sports, subtypes, activity_labels,
                    strict=True,
                )
            ],
        )
    lines += [
        "",
        f"Confidence: {_label(match['confidence'], _CONFIDENCE)}"
        f" | Provisional: {'Yes' if match['provisional'] else 'No'}",
        f"Assessment eligibility: {_label(match['eligibility'], _DECISIONS)}",
        f"Ambiguity: {_label(match['ambiguity'], _AMBIGUITY)}",
    ]
    if match.get("candidate_cap_reached") or match.get("unassessed_competitors"):
        lines.append("Some competing candidates may not have been assessed.")
    lines += [
        "",
        *_table(
            ("Measurement", "Difference (candidate minus source)"),
            [(label, _delta(match, key)) for key, (label, _) in _DELTAS.items()],
        ),
    ]
    coverage, exclusions = [], []
    for key, (label, unit) in _SERIES.items():
        info = match.get("coverage", {}).get(key)
        if info is None:
            coverage.append((label, *([_MISSING] * 6)))
            continue
        fraction = info["coverage_fraction"]
        basis = _label(info.get("basis"), {
            "verified_active_state": "Verified active state",
            "unverified_recorded_state": "Unverified recorded state (identity only)",
        })
        status = _label(info.get("status"), {
            "compared": "Compared",
            "insufficient": "Compared; insufficient coverage",
            "missing_trace": "Not compared: missing trace",
            "missing_clock": "Not compared: missing clock",
            "no_comparable_windows": "Not compared: no comparable windows",
        }) if "status" in info else ("Sufficient" if info["sufficient"] else "Insufficient")
        labels = {
            "missing_sample_edges": "missing sample edges",
            "clock_gap_edges": "clock gap edges",
            "state_transition_edges": "state transition edges",
            "non_active_state_edges": "paused or unknown edges",
            "utc_boundary_windows": "windows without UTC boundary samples",
            "unshared_utc_windows": "unshared UTC windows",
            "utc_endpoint_mismatch_windows": "windows with mismatched UTC endpoints",
        }
        counts = [f"{count} {labels[reason]}"
                  for reason, count in info.get("exclusions", {}).items()
                  if count and reason in labels]
        if counts:
            exclusions.append(f"  - {label}: {', '.join(counts)}")
        coverage.append(
            (
                label,
                basis,
                status,
                _number(info["compared_seconds"], "s"),
                _number(fraction * 100 if fraction is not None else None, "%"),
                _number(info["median_abs_residual"], unit),
                _number(info["p75_abs_residual"], unit),
            )
        )
    lines += [
        "",
        *_table(
            ("Trace", "Comparison basis", "Status", "Compared", "Coverage", "Median", "P75"),
            coverage,
        ),
    ]
    if exclusions:
        lines += ["Trace exclusions:", *exclusions]
    for group, label in (
        ("support", "Agreement"),
        ("limitations", "Gaps / caveats"),
        ("contradictions", "Hard contradictions"),
    ):
        reasons = _match_reasons(match, group)
        lines += [f"{label}:", *(f"  - {reason}" for reason in reasons or ["None reported"])]
    return lines


def _activity_lines(match, timezone, activity_labels):
    source, candidate = match['activities']
    starts, ends = zip(*(_activity_times(item, timezone) for item in (source, candidate)),
                       strict=True)
    rows = [('Local source', *_pair(match)), ('Start', *starts), ('End', *ends)]
    for label, key, unit in (('Elapsed', 'elapsed_s', 's'), ('Distance', 'distance_m', 'm')):
        rows.append((label, *(_number(item.get(key), unit) for item in (source, candidate))))
    for label, key, choices in (('Sport', 'sport', _SPORTS), ('Subtype', 'subtype', _SUBTYPES)):
        rows.append((label, *(_label(item.get(key), choices) for item in (source, candidate))))
    rows.append(('Current title', *(item.get('title') or _MISSING for item in (source, candidate))))
    rows.append(('Canonical link', *activity_labels))
    return [f'Assessment evidence times: {timezone.key} (UTC offsets shown)',
            *_table(('Activity field', 'Source', 'Candidate'), rows)]


def match_text(match, *, timezone=None):
    lines = _match_lines(match, timezone=timezone or ZoneInfo(DEFAULT_TIMEZONE))
    status = match["decision"]["status"]
    lines += ["", f"Current decision: {_label(status, _DECISIONS)}"]
    if status in ("undecided", "reopened_evidence_changed") and _id(match["id"]):
        lines.append(f"Review and confirm: coaching matches confirm {match['id']}")
    elif status in ("reassessment_required", "withdrawn"):
        lines.append("Inspect current evidence and reassess before deciding.")
    return "\n".join(lines)


def queue_match_text(match, *, timezone, confirm, details=False):
    if details:
        lines = _match_lines(match, timezone=timezone)
    else:
        lines = [f"Assessment {_local(match['id'])}"]
        rows = []
        for source, activity in zip(_pair(match), match['activities'], strict=True):
            start, _ = _activity_times(activity, timezone)
            rows.append((source, start, _label(activity.get('sport'), _SPORTS),
                         _number(activity.get('distance_m'), 'm'),
                         activity.get('title') or _MISSING))
        lines += _table(('Local source', 'Start', 'Sport', 'Distance', 'Activity name'), rows)
        confidence = _label(match['confidence'], _CONFIDENCE)
        provisional = ' (provisional)' if match['provisional'] else ''
        lines += [f"Confidence: {confidence}{provisional} | "
                  f"Ambiguity: {_label(match['ambiguity'], _AMBIGUITY)}"]
        if match.get('candidate_cap_reached') or match.get('unassessed_competitors'):
            lines.append('Some competing candidates may not have been assessed.')
        for group, label in (('support', 'Agreement'), ('contradictions', 'Hard conflicts')):
            reasons = _match_reasons(match, group)
            lines.append(f"{label}: {'; '.join(reasons) if reasons else 'None reported'}")
    if confirm is None:
        lines.append('Confirm unavailable: hard conflicts cannot be linked.')
    else:
        after = confirm['canonical_after']
        if after['activity_id'] is None:
            providers = dict(zip((match['source_id'], match['candidate_id']), match['providers'],
                                 strict=True))
            primary = after['primary_source_id']
            lines.append(f'Confirm: create a canonical activity with '
                         f'{_source(primary, providers.get(primary))} as primary.')
            if details:
                lines += _canonical_lines(after, providers)
        else:
            lines.append(f"Confirm: attach to canonical activity {_local(after['activity_id'])}; "
                         'keep its primary and saved values.')
    if confirm and confirm.get('reopened_evidence_changed'):
        lines.append('Previous rejection was for different evidence.')
    return '\n'.join(lines)


def _provenance(ref, providers):
    source = ref.get("source_id")
    if _id(source):
        return _source(source, providers.get(source))
    return _label(ref.get("kind"), {"standalone": "Saved standalone summary", "unknown": "Unknown"})


def _canonical_lines(canonical, providers):
    primary = canonical.get("primary_source_id")
    sources = ", ".join(
        _source(source, providers.get(source)) for source in canonical["source_ids"]
    )
    return [
        f"Primary source: {_source(primary, providers.get(primary)) if primary else 'None set'}",
        f"Linked sources: {sources or 'None'}",
        *_table(
            ("Saved field", "Value", "Provenance"),
            [
                (
                    _FIELDS[key][0],
                    _value(key, canonical["values"].get(key)),
                    _provenance(canonical["provenance"].get(key, {}), providers),
                )
                for key in ("sport_class", "started_at_utc", "distance_m")
            ],
        ),
    ]


def confirmation_text(result, *, show_token=True):
    if "decision_id" in result:
        status = "Previously applied" if result.get("replayed") else "Applied"
        return (
            f"Match confirmation: {status}\nDecision: {_local(result['decision_id'])}"
            f"\nCanonical activity: {_local(result['activity_id'])}"
        )
    match = result["assessment"]
    providers = dict(
        zip((match["source_id"], match["candidate_id"]), match["providers"], strict=True)
    )
    after = result["canonical_after"]
    lines = ["Match confirmation preview — no changes made", "", *_match_lines(match), ""]
    if result.get("reopened_evidence_changed"):
        lines.append("Previous rejection was for different evidence.")
    if after["activity_id"] is None:
        lines += ["Proposed action: create a new canonical activity and link both sources."]
    else:
        lines += [
            f"Proposed action: attach to canonical activity {_local(after['activity_id'])}.",
            "Existing primary and saved values stay unchanged.",
            "Currently linked: "
            + ", ".join(
                _source(source, providers.get(source))
                for source in result["canonicals_before"][0]["source_ids"]
            ),
        ]
    lines += _canonical_lines(after, providers)
    if show_token:
        token = result.get("preview_token")
        lines += [
            "",
            f"Preview token: {token if valid_token(token) else _MISSING}",
            "To apply deliberately, repeat the same confirm command and options with",
            "--apply PREVIEW_TOKEN using the token above (omit --preview).",
        ]
    return "\n".join(lines)


def _input_label(ref):
    ref = ref or {}
    for key, label in (
        ("strava_snapshot_id", "Strava snapshot"),
        ("coros_fit_acquisition_id", "COROS FIT acquisition"),
    ):
        if _id(ref.get(key)):
            return f"{label} {_local(ref[key])}"
    return _MISSING


def _summary_lines(source):
    status = _label(
        source.get("status"),
        {
            "normalized": "Normalized evidence",
            "projected_summary": "Projected summary",
            "unavailable": _MISSING,
        },
    )
    lines = [
        f"Observations: {status}",
        f"Selected input: {_input_label(source.get('selected_input'))}",
    ]
    evidence = source.get("evidence") or {}
    if _id(evidence.get("normalized_id")):
        lines.append(f"Normalized evidence: {_local(evidence['normalized_id'])}")
    if _id(evidence.get("summary_acquisition_id")):
        kind = _label(
            evidence.get("summary_component"),
            {"summary": "Current summary", "legacy_summary": "Legacy summary"},
            "Summary",
        )
        lines.append(f"{kind} acquisition: {_local(evidence['summary_acquisition_id'])}")
    if source.get("observations") is not None:
        observations = source["observations"]
        keys = [
            "sport",
            "sport_class",
            "started_at_utc",
            "ended_at_utc",
            "distance_m",
            "elapsed_seconds",
        ]
        if source.get("provider") == "strava" or observations.get("moving_seconds") is not None:
            keys.append("moving_seconds")
        if source.get("provider") == "coros" or observations.get("timer_seconds") is not None:
            keys.append("timer_seconds")
        if observations.get("projected_timer_seconds") is not None:
            keys.append("projected_timer_seconds")
        lines += _table(
            ("Observed field", "Value"),
            [(_FIELDS[key][0], _value(key, observations.get(key))) for key in keys],
        )
    lines += [f"  - {reason}" for reason in _reasons(source.get("limitations", []))]
    return lines


def _fit_rows(intervals):
    fields = (intervals or {}).get("fields", {})
    return [
        (
            label,
            _number(fields.get(key, {}).get("weighted_mean"), unit),
            _number(fields.get(key, {}).get("valid_seconds"), "s"),
        )
        for key, (label, unit) in _METRICS.items()
        if key != "elevation"
    ]


def _fit_lines(detail):
    coverage = detail["coverage"]
    intervals = detail["metrics"].get("observed_intervals") or {}
    method = detail["method"]
    timer = _label(
        method.get("timer_state"),
        {
            "fit_timer_events": "Recorded FIT timer events",
            "unknown_no_timer_events_assumed_active": "No timer events; usable time assumed active",
        },
    )
    speed = _label(method.get("speed_source"), {
        "valid_native_enhanced_else_valid_native_speed_else_compressed_speed":
            "Enhanced, then native, then compressed FIT speed when valid",
    })
    power = _label(method.get("power_source"), {
        "fit_record_power_measurement_method_unknown": "FIT record; measurement method unknown",
    })
    lines = [
        "FIT metrics (interval-weighted)",
        f"Timer basis: {timer}",
        f"Speed source: {speed}",
        f"Power source: {power}",
        f"Maximum record interval: {_number(method.get('max_interval_seconds'), 's')}",
        f"Eligible active time: {_number(intervals.get('observed_eligible_seconds'), 's')}",
        *_table(("Metric", "Weighted mean", "Valid time"), _fit_rows(intervals)),
    ]
    record_fields = coverage["record_fields"]
    lines += [
        "",
        f"Record coverage: {_number(coverage.get('record_count'))} records; "
        f"{_number(coverage.get('timestamp_count'))} with timestamps",
        *_table(
            ("Field", "Valid", "Missing", "Invalid"),
            [
                (
                    label,
                    *(
                        _number(record_fields.get(key, {}).get(state))
                        for state in ("valid", "missing", "invalid")
                    ),
                )
                for key, label in (
                    ("timestamp", "Timestamp"),
                    ("heart_rate", "Heart rate"),
                    ("power", "Power"),
                    ("cadence", "Cadence"),
                    ("speed", "Native speed"),
                    ("enhanced_speed", "Enhanced speed"),
                )
            ],
        ),
    ]
    if detail.get("laps"):
        lines += [
            "",
            "FIT laps",
            *_table(
                (
                    "Lap",
                    "Recorded distance",
                    "Recorded elapsed",
                    "Recorded timer",
                    "Observed active time",
                    "Interval metrics",
                ),
                [
                    (
                        _number(lap["ordinal"]),
                        *(
                            _number(lap["source_metrics"].get(key, {}).get("value"), unit)
                            for key, unit in (
                                ("total_distance", "m"),
                                ("total_elapsed_time", "s"),
                                ("total_timer_time", "s"),
                            )
                        ),
                        _number(
                            (lap["observed_intervals"] or {}).get("observed_eligible_seconds"), "s"
                        ),
                        _label(
                            lap.get("unavailable_reason"),
                            _REASONS,
                            "Available"
                            if lap["observed_intervals"] and lap.get("unavailable_reason") is None
                            else _MISSING,
                        ),
                    )
                    for lap in detail["laps"]
                ],
            ),
        ]
        for lap in detail["laps"]:
            if lap["observed_intervals"]:
                lines += [
                    "",
                    f"Lap {_number(lap['ordinal'])}: interval metrics",
                    *_table(
                        ("Metric", "Weighted mean", "Valid time"),
                        _fit_rows(lap["observed_intervals"]),
                    ),
                ]
    return lines


def _strava_lines(detail):
    time = detail["coverage"]["time"]
    power = _label(
        detail["method"].get("power_source"),
        {"device_reported": "Device reported", "estimated": "Estimated", "unknown": "Unknown"},
    )
    basis = _label(time.get("sampling_basis"), {"time": "Time", "distance": "Distance"})
    rows = []
    for key, (label, unit) in _METRICS.items():
        if key == "speed":
            continue
        metric = detail["metrics"].get(key, {})
        coverage = detail["coverage"]["fields"].get(key, {})
        rows.append(
            (
                label,
                *(_number(metric.get(f"sample_{stat}"), unit) for stat in ("min", "mean", "max")),
                _number(coverage.get("valid")),
                _number(coverage.get("invalid")),
                _label(coverage.get("status"), _STREAM_STATUS),
            )
        )
    gain = detail["metrics"].get("provider_reported_elevation_gain", {})
    return [
        "Strava stream metrics (unweighted samples)",
        f"Power source: {power}",
        f"Time stream: {_label(time.get('status'), _STREAM_STATUS)}"
        f" | Observed span: {_number(time.get('observed_span_seconds'), 's')}",
        f"Sampling basis: {basis} | Resolution: {_label(time.get('resolution'), _CONFIDENCE)}",
        *_table(("Metric", "Min", "Mean", "Max", "Valid", "Invalid", "Status"), rows),
        f"Provider-reported elevation gain: {_number(gain.get('value'), 'm')}",
    ]


def _detail_lines(detail):
    lines = [f"Detailed input: {_input_label(detail.get('input'))}"]
    if detail.get("status") != "reviewed":
        lines.append("Detailed metrics: Unavailable")
    elif detail.get("provider") == "coros":
        lines += _fit_lines(detail)
    elif detail.get("provider") == "strava":
        refs = detail["fetches"]
        lines += _table(
            ("Strava input", "Local fetch", "Local acquisition"),
            [
                (
                    role.title(),
                    _local(refs.get(role, {}).get("fetch_id")),
                    _local(refs.get(role, {}).get("acquisition_id")),
                )
                for role in ("summary", "detail", "streams")
            ],
        )
        lines += _strava_lines(detail)
    lines += [f"  - {reason}" for reason in _reasons(detail.get("limitations", []))]
    return lines


def activity_text(result):
    canonical = result["canonical"]
    providers = {source["source_id"]: source.get("provider") for source in result["sources"]}
    lines = [
        f"Canonical activity {_local(canonical['activity_id'])} — frozen summary",
        *_canonical_lines(canonical, providers),
    ]
    detailed = {source["source_id"]: source for source in result["detailed_sources"]}
    for source in result["sources"]:
        local_id = source["source_id"]
        lines += [
            "",
            f"Linked source: {_source(local_id, source.get('provider'))}",
            *_summary_lines(source),
            "",
            *_detail_lines(detailed.get(local_id, {})),
        ]
    for label, conflicts, canonical_conflict in (
        ("Disagreements with frozen values", result["canonical_conflicts"], True),
        ("Disagreements between linked sources", result["complementary_conflicts"], False),
    ):
        lines += ["", label]
        rows = []
        for conflict in conflicts:
            key = conflict["field"]
            if key not in _FIELDS:
                continue
            if canonical_conflict:
                source_id = conflict["source_id"]
                rows.append(
                    (
                        _FIELDS[key][0],
                        _value(key, conflict["canonical_value"]),
                        _source(source_id, providers.get(source_id)),
                        _value(key, conflict["source_value"]),
                    )
                )
            else:
                for item in conflict["observations"]:
                    source_id = item["source_id"]
                    rows.append(
                        (
                            _FIELDS[key][0],
                            _source(source_id, providers.get(source_id)),
                            _value(key, item["value"]),
                        )
                    )
        if rows:
            headers = (
                ("Field", "Frozen", "Local source", "Observed")
                if canonical_conflict
                else ("Field", "Local source", "Observed")
            )
            lines += _table(headers, rows)
        else:
            lines.append("None among comparable values.")
    return "\n".join(lines)
