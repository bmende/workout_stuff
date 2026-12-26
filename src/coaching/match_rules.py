"""Deterministic, conservative matching heuristics; no decisions or provider IO."""

from bisect import bisect_left
from math import ceil, floor, fsum, isfinite
from statistics import median

RULES_VERSION = "local-match-v3"
TRACE_POLICY_VERSION = "verified-trace-v1"
TRACE_MIN_SECONDS = 60
TRACE_MIN_COVERAGE = 0.8
# (series key, maximum median residual, maximum p75 residual, minimum signal).
_TRACE_CHANNELS = {
    "distance_progression": ("distance_series_m", 0.25, 0.5, 100),
    "heart_rate": ("hr_series_bpm", 3, 5, 10),
}
WINDOW_SECONDS = 300
TIGHT_TIME_SECONDS = 20
MAX_DURATION = 7 * 86400
MAX_POINTS = 24_000
MAX_GAP = 10
BIN_SECONDS = 10
SAMPLE_TOLERANCE = 2
MIN_SECONDS = 60
MIN_COVERAGE = 0.5
TRACE_BASES = ("verified_active_state", "unverified_recorded_state")
TRACE_STATUSES = ("missing_trace", "missing_clock", "no_comparable_windows", "insufficient",
                  "compared")
TRACE_EXCLUSIONS = ("missing_sample_edges", "clock_gap_edges", "state_transition_edges",
                    "non_active_state_edges", "utc_boundary_windows", "unshared_utc_windows",
                    "utc_endpoint_mismatch_windows")


def _runs(times, states, values, exclusions):
    """Index continuous edges within single recorded intervals, counting excluded edges."""
    state_idx, first = 0, None
    for i in range(1, len(times)):
        left, right = times[i - 1], times[i]
        previous_state = state_idx
        while state_idx < len(states) and states[state_idx][1] <= left:
            state_idx += 1
        reason = None
        if values[i - 1] is None or values[i] is None:
            reason = "missing_sample_edges"
        elif right - left > MAX_GAP:
            reason = "clock_gap_edges"
        elif (state_idx == len(states) or states[state_idx][0] > left
              or right > states[state_idx][1]):
            reason = "state_transition_edges"
        elif states[state_idx][2] != "active":
            reason = "non_active_state_edges"
        if first is not None and (reason or previous_state != state_idx):
            yield first, i - 1
            first = None
        if reason:
            exclusions[reason] += 1
        elif first is None:
            first = i - 1
    if first is not None:
        yield first, len(times) - 1


def _nearest(times, target, first, last):
    idx = bisect_left(times, target, first, last + 1)
    idx = min(range(max(first, idx - 1), min(last, idx) + 1),
              key=lambda i: (abs(times[i] - target), i))
    return idx if abs(times[idx] - target) <= SAMPLE_TOLERANCE else None


def _bins(data, states, values, exclusions):
    start, times = data["start"], data["time_s"]
    for first, last in _runs(times, states, values, exclusions):
        for bucket in range(ceil((start + times[first]) / BIN_SECONDS),
                            floor((start + times[last]) / BIN_SECONDS)):
            left = bucket * BIN_SECONDS - start
            a = _nearest(times, left, first, last)
            b = _nearest(times, left + BIN_SECONDS, first, last)
            if a is not None and b is not None and a != b:
                yield bucket, (start + times[a], start + times[b], values[a], values[b])
            else:
                exclusions["utc_boundary_windows"] += 1


def _series(a, b, key, *, signal=None):
    distance = key == "distance_series_m"
    inputs = (a, b)
    states = [d.get("identity_state_intervals", d["state_intervals"]) for d in inputs]
    unverified = any("identity_state_intervals" in d for d in inputs)
    basis = TRACE_BASES[1] if unverified else TRACE_BASES[0]
    exclusions = dict.fromkeys(TRACE_EXCLUSIONS, 0)
    duration = max(
        max(0, (d["end"] - d["start"]) - sum(y - x for x, y, s in runs if s == "paused"))
        if d["end"] is not None and d["start"] is not None else 0
        for d, runs in zip(inputs, states, strict=True)
    )
    errors = []
    levels = ([], []) if signal is not None else None
    if any(d.get(key) is None or not d["time_s"] for d in inputs):
        status = "missing_trace"
    elif any(d["start"] is None or d["end"] is None for d in inputs):
        status = "missing_clock"
    else:
        left, right = (dict(_bins(d, runs, d[key], exclusions))
                       for d, runs in zip(inputs, states, strict=True))
        exclusions["unshared_utc_windows"] = len(left.keys() ^ right.keys())
        for bucket in left.keys() & right.keys():
            at0, at1, av0, av1 = left[bucket]
            bt0, bt1, bv0, bv1 = right[bucket]
            if max(abs(at0 - bt0), abs(at1 - bt1)) > SAMPLE_TOLERANCE:
                exclusions["utc_endpoint_mismatch_windows"] += 1
                continue
            if distance:
                # Compare progression, not total-to-date reading or a rebased time axis.
                a_gain, b_gain = av1 - av0, bv1 - bv0
                errors.append(abs(a_gain / (at1 - at0) - b_gain / (bt1 - bt0)))
                if levels is not None:
                    levels[0].append(a_gain)
                    levels[1].append(b_gain)
            else:
                errors.append((abs(av0 - bv0) + abs(av1 - bv1)) / 2)
                if levels is not None:
                    levels[0].extend((av0, av1))
                    levels[1].extend((bv0, bv1))
        status = "insufficient" if errors else "no_comparable_windows"
    seconds = BIN_SECONDS * len(errors)
    fraction = min(1, seconds / duration) if duration else None
    sufficient = seconds >= MIN_SECONDS and fraction is not None and fraction >= MIN_COVERAGE
    if sufficient:
        status = "compared"
    median_error = median(errors) if errors else None
    p75 = _nearest_rank(sorted(errors), 0.75) if errors else None
    if signal is not None:
        measure = "progress_m" if distance else "range_bpm"
        motion = None
        if errors and all(isfinite(value) for side in levels for value in side):
            motion = [fsum(side) if distance else max(side) - min(side) for side in levels]
        signal.update(basis=basis, status=status, sufficient=sufficient,
                      compared_seconds=seconds, denominator_seconds=duration,
                      coverage_fraction=fraction, median_abs_residual=median_error,
                      p75_abs_residual=p75, **{measure: min(motion) if motion else None})
    return {"basis": basis, "performed": bool(errors), "status": status, "exclusions": exclusions,
            "bins": len(errors), "compared_seconds": seconds, "denominator_seconds": duration,
            "coverage_fraction": round(fraction, 4) if fraction is not None else None,
            "sufficient": sufficient,
            "median_abs_residual": round(median_error, 4) if errors else None,
            "p75_abs_residual": round(p75, 4) if errors else None,
            "residual_unit": "m/s" if distance else "bpm"}


def _nearest_rank(sorted_values, fraction):
    return sorted_values[ceil(len(sorted_values) * fraction) - 1]


def trace_corroboration(a, b):
    """Return independent trace support, not permission to link the pair.

    Call with current normalized matching inputs, not a saved assessment. The
    result does not supersede manual match rules (including trace conflicts).
    """
    signals = {}
    channels = []
    for label, (key, max_median, max_p75, min_signal) in _TRACE_CHANNELS.items():
        signal = signals[label] = {}
        _series(a, b, key, signal=signal)
        measure = signal["progress_m" if label == "distance_progression" else "range_bpm"]
        med, p75 = signal["median_abs_residual"], signal["p75_abs_residual"]
        if (signal["status"] == "compared" and signal["sufficient"]
                and signal["compared_seconds"] >= TRACE_MIN_SECONDS
                and signal["coverage_fraction"] >= TRACE_MIN_COVERAGE
                and isfinite(med) and med <= max_median
                and isfinite(p75) and p75 <= max_p75
                and measure is not None and isfinite(measure) and measure >= min_signal):
            channels.append(label)
    return {"policy_version": TRACE_POLICY_VERSION, "corroborated": bool(channels),
            "channels": channels, "signals": signals}


def compare(a, b, links):
    limits, support, hard = set(), [], []
    if a.get("conflicting_strava_sport") or b.get("conflicting_strava_sport"):
        hard.append("conflicting_strava_sport")
    if a["sport"] == "unknown" or b["sport"] == "unknown":
        limits.add("unknown_sport")
    elif a["sport"] != b["sport"]:
        hard.append("different_sports")
    if a["subtype"] == "unknown" or b["subtype"] == "unknown":
        limits.add("unknown_subtype")
    elif a["subtype"] != b["subtype"]:
        hard.append("different_sport_subtypes")
    if all(link is not None for link in links) and links[0] != links[1]:
        hard.append("different_canonical_groups")

    residuals = {}
    unlike_states = not (a["state_kind"] == b["state_kind"] and a["state_kind"] is not None)
    for label, key, floor_s, ratio in (
        ("utc_start_s", "start", 90, 0), ("utc_end_s", "end", 120, 0),
        ("elapsed_s", "elapsed_s", 120, .15),
        ("timer_or_moving_s", "timer_or_moving_s", 120, .25),
        ("total_distance_m", "distance_m", 300, .2),
    ):
        x, y = a[key], b[key]
        residuals[label] = None if x is None or y is None else round(y - x, 4)
        if x is None or y is None:
            limits.add(f"missing_{label}")
            continue
        gap = abs(y - x)
        threshold = max(floor_s, ratio * max(abs(x), abs(y)))
        if label == "timer_or_moving_s" and unlike_states:
            limits.add("timer_and_moving_time_differ_in_meaning")
            if gap > threshold:
                limits.add("large_timer_vs_moving_residual")
        elif gap > threshold:
            hard.append(f"large_{label}_residual")
        elif gap > threshold / 2:
            limits.add(f"moderate_{label}_residual")

    close_start = a["start"] is not None and b["start"] is not None and (
        abs(b["start"] - a["start"]) <= TIGHT_TIME_SECONDS)
    tight_timing = close_start and all(d.get("trusted_bounds") for d in (a, b)) and (
        abs(b["end"] - a["end"]) <= TIGHT_TIME_SECONDS)
    if tight_timing:
        support.append("close_utc_bounds")
    elif close_start:
        support.append("close_utc_start")

    series = {}
    for label, key, conflict in (
        ("distance_progression", "distance_series_m", 1.5), ("heart_rate", "hr_series_bpm", 18),
    ):
        metric = series[label] = _series(a, b, key)
        if not metric["sufficient"]:
            limits.add(f"insufficient_{label}_coverage")
        elif (metric["median_abs_residual"] >= conflict
              or metric["p75_abs_residual"] >= 2 * conflict):
            hard.append(f"conflicting_{label}")

    resolved = links[0] is not None and links[0] == links[1]
    eligibility = "already_resolved" if resolved else "ineligible" if hard else "eligible"
    # A linked pair still has match evidence, but no longer competes for a link.
    can_score = not hard and residuals["utc_start_s"] is not None
    plausible = eligibility == "eligible" and can_score
    confidence = "low"
    if can_score and tight_timing:
        confidence = "high"
    elif can_score and close_start and residuals["utc_end_s"] is not None:
        confidence = "medium"
    return dict(eligibility=eligibility, plausible=plausible, confidence=confidence,
                provisional=not tight_timing, residuals=residuals, coverage=series,
                support=support, contradictions=hard, limitations=sorted(limits))
