"""Deterministic, conservative matching heuristics; no decisions or provider IO."""

from bisect import bisect_left
from math import ceil, floor
from statistics import median

RULES_VERSION = "local-match-v1"
WINDOW_SECONDS = 300
MAX_DURATION = 7 * 86400
MAX_POINTS = 24_000
MAX_GAP = 10
BIN_SECONDS = 10
SAMPLE_TOLERANCE = 2
MIN_SECONDS = 60
MIN_COVERAGE = 0.5


def _runs(data, values):
    """Index continuous valid active edges (never bridge a null, pause or clock gap)."""
    times, states = data["time_s"], data["state_intervals"]
    state_idx, first = 0, None
    for i in range(1, len(times)):
        left, right = times[i - 1], times[i]
        while state_idx < len(states) and states[state_idx][1] <= left:
            state_idx += 1
        if (state_idx < len(states) and states[state_idx][0] <= left
                and right <= states[state_idx][1] and states[state_idx][2] == "active"
                and right - left <= MAX_GAP and values[i - 1] is not None
                and values[i] is not None):
            if first is None:
                first = i - 1
        elif first is not None:
            yield first, i - 1
            first = None
    if first is not None:
        yield first, len(times) - 1


def _nearest(times, target, first, last):
    idx = bisect_left(times, target, first, last + 1)
    idx = min(range(max(first, idx - 1), min(last, idx) + 1),
              key=lambda i: (abs(times[i] - target), i))
    return idx if abs(times[idx] - target) <= SAMPLE_TOLERANCE else None


def _bins(data, key):
    values = data.get(key)
    if values is None or data["start"] is None:
        return
    start, times = data["start"], data["time_s"]
    for first, last in _runs(data, values):
        for bucket in range(ceil((start + times[first]) / BIN_SECONDS),
                            floor((start + times[last]) / BIN_SECONDS)):
            left = bucket * BIN_SECONDS - start
            a = _nearest(times, left, first, last)
            b = _nearest(times, left + BIN_SECONDS, first, last)
            if a is not None and b is not None and a != b:
                yield bucket, (start + times[a], start + times[b], values[a], values[b])


def _series(a, b, key):
    distance = key == "distance_series_m"
    bins = dict(_bins(a, key))
    errors = []
    for bucket, (bt0, bt1, bv0, bv1) in _bins(b, key):
        if bucket not in bins:
            continue
        at0, at1, av0, av1 = bins[bucket]
        if max(abs(at0 - bt0), abs(at1 - bt1)) > SAMPLE_TOLERANCE:
            continue
        if distance:
            # Compare progression, not total-to-date reading or a rebased time axis.
            errors.append(abs((av1 - av0) / (at1 - at0) - (bv1 - bv0) / (bt1 - bt0)))
        else:
            errors.append((abs(av0 - bv0) + abs(av1 - bv1)) / 2)
    duration = max(
        max(0, (d["end"] - d["start"]) - sum(y - x for x, y, s in d["state_intervals"]
                                               if s == "paused"))
        if d["end"] is not None and d["start"] is not None else 0 for d in (a, b)
    )
    seconds = BIN_SECONDS * len(errors)
    fraction = min(1, seconds / duration) if duration else 0
    sufficient = seconds >= MIN_SECONDS and fraction >= MIN_COVERAGE
    p75 = sorted(errors)[ceil(len(errors) * 0.75) - 1] if sufficient else None
    return {"bins": len(errors), "compared_seconds": seconds, "denominator_seconds": duration,
            "coverage_fraction": round(fraction, 4), "sufficient": sufficient,
            "median_abs_residual": round(median(errors), 4) if sufficient else None,
            "p75_abs_residual": round(p75, 4) if sufficient else None,
            "residual_unit": "m/s" if distance else "bpm"}


def compare(a, b, links):
    limits, support, hard = set(), [], []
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
        elif abs(y - x) > max(floor_s, ratio * max(abs(x), abs(y))):
            hard.append(f"large_{label}_residual")
        elif label == "utc_start_s" and abs(y - x) <= 20:
            support.append("close_utc_start")
        elif abs(y - x) > max(floor_s, ratio * max(abs(x), abs(y))) / 2:
            limits.add(f"moderate_{label}_residual")

    if a["state_kind"] != b["state_kind"] and residuals["timer_or_moving_s"] is not None:
        limits.add("timer_and_moving_time_differ_in_meaning")
        if "large_timer_or_moving_s_residual" in hard:
            hard.remove("large_timer_or_moving_s_residual")
            limits.add("large_timer_vs_moving_residual")

    series = {}
    for label, key, close, conflict in (
        ("distance_progression", "distance_series_m", .45, 1.5),
        ("heart_rate", "hr_series_bpm", 6, 18),
    ):
        metric = series[label] = _series(a, b, key)
        if not metric["sufficient"]:
            limits.add(f"insufficient_{label}_coverage")
        elif metric["median_abs_residual"] >= conflict or metric["p75_abs_residual"] >= 2*conflict:
            hard.append(f"conflicting_{label}")
        elif metric["p75_abs_residual"] <= close:
            support.append(f"close_{label}")

    provisional = not any(value["sufficient"] for value in series.values())
    if provisional:
        limits.add("summary_only_provisional")
    resolved = links[0] is not None and links[0] == links[1]
    eligibility = "already_resolved" if resolved else "ineligible" if hard else "eligible"
    plausible = (eligibility == "eligible" and residuals["utc_start_s"] is not None)
    high = (plausible and not limits and all(f"close_{key}" in support for key in series)
            and "close_utc_start" in support)
    # The timer/moving distinction is expected for the two supported providers.
    high |= (plausible and limits == {"timer_and_moving_time_differ_in_meaning"}
             and all(f"close_{key}" in support for key in series) and "close_utc_start" in support)
    confidence = "high" if high else "medium" if plausible and not provisional and any(
        f"close_{key}" in support for key in series) else "low"
    return dict(eligibility=eligibility, plausible=plausible, confidence=confidence,
                provisional=provisional, residuals=residuals, coverage=series,
                support=support, contradictions=hard, limitations=sorted(limits))
