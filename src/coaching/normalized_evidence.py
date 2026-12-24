"""Pure offline evidence normalization, without any matching or alignment decisions."""

from bisect import bisect_right
from datetime import datetime, timedelta
from hashlib import sha256
from math import isfinite

from .acquisition_storage import json_text
from .fit import MAX_INTERVAL_SECONDS, _timer_boundaries, _utc_timestamp

RULES_VERSION = "normalized-evidence-v4"
MAX_POINTS = 200_000
_STREAM_UNITS = {"time": "s", "distance": "m", "heartrate": "bpm", "moving": "bool"}
_STRAVA_SPORTS = {
    "Run": ("running", "outdoor"), "TrailRun": ("running", "outdoor"),
    "VirtualRun": ("running", "virtual"), "Ride": ("cycling", "outdoor"),
    "GravelRide": ("cycling", "outdoor"), "MountainBikeRide": ("cycling", "outdoor"),
    "VirtualRide": ("cycling", "virtual"), "EBikeRide": ("cycling", "ebike"),
    "EMountainBikeRide": ("cycling", "ebike"),
}


class EvidenceError(ValueError):
    """Safe-to-display failure to build normalized evidence."""


def _number(value, low=0, high=2**53 - 1):
    if type(value) in (int, float) and low <= value <= high and isfinite(value):
        return float(value) + 0.0
    return None


def _utc(value):
    if isinstance(value, str):
        try:
            return _utc_timestamp(datetime.fromisoformat(value))
        except ValueError:
            pass
    return _utc_timestamp(value)


def _end(start, elapsed):
    if start is not None and elapsed is not None:
        try:
            return start + timedelta(seconds=elapsed)
        except OverflowError:
            pass
    return None


def _strava_sport(value, trainer):
    sport, subtype = (
        _STRAVA_SPORTS.get(value, ("unknown", "unknown"))
        if isinstance(value, str) else ("unknown", "unknown")
    )
    if subtype == "outdoor" and trainer is not False:
        return sport, "indoor" if trainer is True else "unknown"
    return sport, subtype


def _fit_sport(session):
    sport, subtype = session.get("sport"), session.get("sub_sport")
    if sport == "e_biking":
        return "cycling", "ebike"
    if sport not in ("running", "cycling"):
        return "unknown", "unknown"
    if subtype == "virtual_activity":
        return sport, "virtual"
    if sport == "cycling":
        if subtype in ("e_bike_fitness", "e_bike_mountain"):
            return sport, "ebike"
        if subtype in ("road", "mountain", "cyclocross", "track_cycling", "gravel_cycling"):
            return sport, "outdoor"
    if (sport == "cycling" and subtype in ("indoor_cycling", "spin")) or (
        sport == "running" and subtype in ("indoor_running", "treadmill")
    ):
        return sport, "indoor"
    if sport == "running" and subtype in ("street", "trail", "track"):
        return sport, "outdoor"
    return sport, "unknown"


def _runs(intervals, left, right, state):
    if right <= left:
        return
    if intervals and intervals[-1][1:] == [left, state]:
        intervals[-1][1] = right
    else:
        intervals.append([left, right, state])


def _moving_intervals(times, moving, duration):
    intervals = []
    if not times or moving is None:
        _runs(intervals, 0, duration, "unknown")
        return intervals
    _runs(intervals, 0, times[0], "unknown")
    for i, (left, right) in enumerate(zip(times, times[1:], strict=False)):
        state = "unknown"
        if right - left <= MAX_INTERVAL_SECONDS and moving[i] is moving[i + 1]:
            state = {True: "active", False: "paused", None: "unknown"}[moving[i]]
        _runs(intervals, left, right, state)
    _runs(intervals, times[-1], duration, "unknown")
    return intervals


def _finish(start, end, elapsed, timer, total_distance, sport, times, distance, hr, states,
            limitations, provenance):
    duration = (end - start).total_seconds() if start is not None and end is not None else 0
    source_states = states
    known_active = sum(right - left for left, right, state in states if state == "active")
    known_paused = sum(right - left for left, right, state in states if state == "paused")
    is_fit = provenance["states"] == "fit.event.timer"
    tolerance = 0.001 if is_fit else 0
    # Both providers bound state intervals to the coverage window. Unknown time can
    # contribute any amount, so only totals outside this range contradict the states.
    if timer is not None and not (
        known_active - tolerance <= timer <= duration - known_paused + tolerance
    ):
        limitations.add("fit_timer_duration_conflict" if is_fit else "strava_moving_time_conflict")
        states = [[0, duration, "unknown"]] if duration else []
    coverage = {
        key: {"valid_samples": sum(v is not None for v in values), "observed_seconds": 0.0,
              "active_seconds": 0.0}
        for key, values in (("time", times), ("distance", distance or []), ("hr", hr or []))
    }
    gaps = {key: [] for key in coverage}
    last_observed = dict.fromkeys(coverage, 0)
    state_ends = [interval[1] for interval in states]
    for i, (left, right) in enumerate(zip(times, times[1:], strict=False)):
        if right - left > MAX_INTERVAL_SECONDS:
            continue
        state_idx = bisect_right(state_ends, left)
        # An edge crossing a pause, unknown state or transition is never active evidence.
        active = (state_idx < len(states) and states[state_idx][2] == "active"
                  and right <= states[state_idx][1])
        for key, values in (("time", times), ("distance", distance), ("hr", hr)):
            if values is not None and values[i] is not None and values[i + 1] is not None:
                _runs(gaps[key], last_observed[key], left, "unobserved")
                last_observed[key] = right
                coverage[key]["observed_seconds"] += right - left
                if active:
                    coverage[key]["active_seconds"] += right - left
    for key in coverage:
        _runs(gaps[key], last_observed[key], duration, "unobserved")
    if not coverage["time"]["active_seconds"]:
        limitations.add("no_observed_active_time")
    if start is None or end is None:
        limitations.add("missing_utc_identity_anchors")
    if sport[0] == "unknown":
        limitations.add("unknown_sport")
    if sport[1] == "unknown":
        limitations.add("unknown_subtype")
    if not any(coverage[key]["active_seconds"] for key in ("distance", "hr")):
        limitations.add("insufficient_detailed_evidence")
    # Provenance and diagnostic reason strings do not stand in for actual comparable data.
    matching = {
        "start_utc": start.isoformat() if start is not None else None,
        "end_utc": end.isoformat() if end is not None else None,
        "elapsed_s": elapsed, "timer_or_moving_s": timer, "distance_m": total_distance,
        "sport": sport[0], "subtype": sport[1], "time_s": times,
        "distance_series_m": distance, "hr_series_bpm": hr,
        "state_intervals": states,
    }
    fingerprint = sha256(json_text(["matching-content-v1", matching]).encode()).hexdigest()
    return {"matching": matching, "fingerprint": fingerprint, "limitations": sorted(limitations),
            "coverage": coverage, "gaps": gaps, "coverage_window_s": duration,
            "source_state_intervals": source_states, "provenance": provenance}


def _distance(values, limitations):
    previous = None
    for value in values:
        if value is not None:
            if previous is not None and value < previous:
                # Epoch offsets cannot be recovered safely; do not stitch either side.
                limitations.add("distance_reset")
                return None
            previous = value
    return values if any(v is not None for v in values) else None


def _stream(streams, key, limitations):
    value = streams.get(key)
    if value is None:
        limitations.add(f"missing_{key}_stream")
        return None
    data = value.get("data") if isinstance(value, dict) else None
    if isinstance(data, list) and len(data) > MAX_POINTS:
        raise EvidenceError("Strava evidence sample budget exceeded")
    if (not isinstance(data, list) or not data or value.get("type", key) != key
            or value.get("series_type") not in ("time", "distance")
            or value.get("units", _STREAM_UNITS[key]) != _STREAM_UNITS[key]
            or ("resolution" in value and value["resolution"] not in ("low", "medium", "high"))
            or ("original_size" in value and (type(value["original_size"]) is not int
                                             or value["original_size"] < len(data)))):
        limitations.add(f"invalid_{key}_stream_metadata")
        return None
    return value


def normalize_strava(summary, detail, streams, *, start, elapsed):
    """Normalize a single keyed response; the service validates acquisition identity."""
    limitations = set()
    start, elapsed = _utc(start), _number(elapsed)
    end = _end(start, elapsed)
    if end is None:
        raise EvidenceError("Strava evidence has invalid UTC anchors")
    trainer = detail.get("trainer", summary.get("trainer"))
    sport = _strava_sport(detail.get("sport_type"), trainer)
    summary_sport = _strava_sport(summary.get("sport_type"), summary.get("trainer", trainer))
    if summary_sport[0] != "unknown" and sport[0] != "unknown" and summary_sport != sport:
        sport = ("unknown", "unknown")
        limitations.add("conflicting_strava_sport")
    moving_time = _number(detail.get("moving_time"), high=elapsed)
    total_distance = _number(detail.get("distance"))
    time_stream = _stream(streams, "time", limitations)
    times = []
    if time_stream is not None:
        raw_times = time_stream["data"]
        edges = zip(raw_times, raw_times[1:], strict=False)
        if (all(type(t) is int and 0 <= t <= elapsed for t in raw_times)
                and all(left < right for left, right in edges)):
            times = [float(t) for t in raw_times]
        else:
            limitations.add("invalid_time_offsets")
    aligned = {}
    for key in ("distance", "heartrate", "moving"):
        candidate = _stream(streams, key, limitations)
        if candidate is None:
            continue
        if time_stream is not None and time_stream["series_type"] == "distance":
            limitations.add(f"{key}_alignment_unverified")
            continue
        # Time-basis-only local policy, not proof of a shared, unsampled index.
        if (not times or candidate["series_type"] != time_stream["series_type"]
                or len(candidate["data"]) != len(times)
                or time_stream.get("original_size") != len(times)
                or candidate.get("original_size") != len(times)
                or time_stream.get("resolution") != candidate.get("resolution")):
            limitations.add(f"unaligned_{key}_stream")
            continue
        if key == "moving":
            values = [v if type(v) is bool else None for v in candidate["data"]]
        elif key == "heartrate":
            values = [_number(v, 1, 254) for v in candidate["data"]]
        else:
            values = [_number(v) for v in candidate["data"]]
        if any(v is None for v in values):
            limitations.add(f"invalid_{key}_samples")
        aligned[key] = (_distance(values, limitations) if key == "distance"
                        else values if any(v is not None for v in values) else None)
    return _finish(start, end, elapsed, moving_time, total_distance, sport, times,
                   aligned.get("distance"), aligned.get("heartrate"),
                   _moving_intervals(times, aligned.get("moving"), elapsed), limitations,
                   {"anchors": "strava_detail.start_date/elapsed_time",
                    "samples": "strava_keyed_time_streams", "states": "strava_moving_not_timer"})


def normalize_fit(session_list, records, events):
    """Use native decoder fields from one verified FIT session only."""
    limitations = set()
    provenance = {"anchors": "fit.session.start_time/timestamp/total_elapsed_time",
                  "samples": "fit.record.timestamp/distance/heart_rate",
                  "states": "fit.event.timer", "timer": "fit.session.total_timer_time",
                  "distance": "fit.session.total_distance"}
    if len(session_list) != 1:
        limitations.add("multiple_fit_sessions" if session_list else "missing_fit_session")
        return _finish(None, None, None, None, None, ("unknown", "unknown"), [], None,
                       None, [], limitations, provenance)
    session = session_list[0]
    start, end = (_utc_timestamp(session.get(k)) for k in ("start_time", "timestamp"))
    elapsed = _number(session.get("total_elapsed_time"))
    sport = _fit_sport(session)
    if start is None or end is None or end <= start or elapsed is None or (
        abs((end - start).total_seconds() - elapsed) > 1
    ):
        limitations.add("invalid_fit_session_bounds")
        return _finish(None, None, None, None, None, sport, [], None, None, [], limitations,
                       provenance)
    duration = (end - start).total_seconds()
    timer = _number(session.get("total_timer_time"), high=elapsed)
    total_distance = _number(session.get("total_distance"))
    times, distance, hr = [], [], []
    previous_stamp = None
    for record in records:
        stamp = _utc_timestamp(record.get("timestamp"))
        if stamp is None or (previous_stamp is not None and stamp <= previous_stamp):
            limitations.add("invalid_fit_record_clock")
            times, distance, hr = [], [], []
            break
        previous_stamp = stamp
        if not start <= stamp <= end:
            limitations.add("fit_records_outside_session")
            continue
        times.append((stamp - start).total_seconds())
        distance.append(_number(record.get("distance")))
        hr.append(_number(record.get("heart_rate"), 1, 254))
    for key, values in (("distance", distance), ("hr", hr)):
        if any(v is None for v in values):
            limitations.add(f"missing_or_invalid_fit_{key}_samples")
    _, stamps, labels, codes = _timer_boundaries(events)
    limitations.update(codes)
    if not stamps:
        limitations.add("fit_timer_unobserved")
    states, position, state = [], 0, "unknown"
    for stamp, label in zip(stamps, labels, strict=True):
        if start <= stamp <= end:
            boundary = (stamp - start).total_seconds()
            _runs(states, position, boundary, state)
            position, state = boundary, label
        else:
            limitations.add("fit_timer_events_outside_session")
    _runs(states, position, duration, state)
    return _finish(start, end, elapsed, timer, total_distance, sport, times,
                   _distance(distance, limitations), hr if any(v is not None for v in hr) else None,
                   states, limitations, provenance)
