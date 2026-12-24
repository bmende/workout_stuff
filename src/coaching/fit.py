"""Original FIT import and complete-record deterministic coverage review."""

from __future__ import annotations

import gzip
import hashlib
import os
import stat
import tempfile
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from math import isfinite
from pathlib import Path
from typing import Any

import fitdecode

from .fit_decode import MAX_FIT_BYTES, DecodedFit, FitDecodeError, decode_fit
from .models import Review


class FitImportError(ValueError):
    pass


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def _decoder_path(source: Path, raw_dir: Path) -> Iterator[Path]:
    """Yield a FIT path, bounded and private when ``source`` is compressed."""
    if source.suffix.lower() != ".gz":
        yield source
        return

    temporary_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=raw_dir, prefix=f".{source.stem}.", suffix=".decoded.tmp", delete=False
        ) as out:
            temporary_name = out.name
            if stat.S_IMODE(os.fstat(out.fileno()).st_mode) != 0o600:
                raise FitImportError("temporary FIT file is not private")
            total = 0
            with gzip.open(source, "rb") as inp:
                while chunk := inp.read(1024 * 1024):
                    total += len(chunk)
                    if total > MAX_FIT_BYTES:
                        raise FitImportError("decompressed FIT exceeds byte limit")
                    out.write(chunk)
        Path(temporary_name).chmod(0o600)
        yield Path(temporary_name)
    finally:
        if temporary_name is not None:
            Path(temporary_name).unlink(missing_ok=True)


def import_fit(source: Path, raw_dir: Path, *, with_parser=False):
    """Validate and content-address an explicit local FIT/FIT.GZ import."""
    try:
        source_size = source.stat().st_size
    except OSError as exc:
        raise FitImportError("FIT file is missing or exceeds byte limit") from exc
    if not source.is_file() or source_size > MAX_FIT_BYTES:
        raise FitImportError("FIT file is missing or exceeds byte limit")
    raw_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        raw_info = raw_dir.lstat()
    except OSError as exc:
        raise FitImportError("FIT storage directory is unavailable") from exc
    uid = getattr(os, "getuid", lambda: raw_info.st_uid)()
    if (
        stat.S_ISLNK(raw_info.st_mode)
        or not stat.S_ISDIR(raw_info.st_mode)
        or raw_info.st_uid != uid
        or raw_info.st_mode & 0o077
    ):
        raise FitImportError("FIT storage directory is not private")
    compressed = source.suffix.lower() == ".gz"
    try:
        with _decoder_path(source, raw_dir) as candidate:
            parsed = _decode_path(candidate, collect=False)
    except (OSError, EOFError) as exc:
        raise FitImportError("FIT.GZ file is unreadable") from exc
    except FitImportError:
        raise
    except Exception as exc:
        raise FitImportError("file is not a readable FIT file") from exc

    digest = file_hash(source)
    suffix = ".fit.gz" if compressed else ".fit"
    stored = raw_dir / f"{digest}{suffix}"
    if not stored.exists():
        temporary_name: str | None = None
        try:
            fd, temporary_name = tempfile.mkstemp(
                dir=raw_dir, prefix=f".{digest}.", suffix=".raw.tmp"
            )
            os.fchmod(fd, 0o600)
            with source.open("rb") as source_handle, os.fdopen(fd, "wb") as temporary:
                fd = -1
                while chunk := source_handle.read(1024 * 1024):
                    temporary.write(chunk)
                temporary.flush()
                os.fsync(temporary.fileno())
            os.replace(temporary_name, stored)
            temporary_name = None
        finally:
            if temporary_name is not None:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass
    return (digest, stored, parsed.parser) if with_parser else (digest, stored)


def _decode_path(path: Path, *, collect=True) -> DecodedFit:
    try:
        with path.open('rb') as handle:
            return decode_fit(handle.read(MAX_FIT_BYTES + 1), collect=collect,
                              allow_strict_chains=True)
    except FitDecodeError as exc:
        raise FitImportError(f'file is not a readable FIT file ({exc})') from None


MAX_INTERVAL_SECONDS = 10
# FIT profile ranges in decoded units, excluding reserved invalid sentinels.
_SAMPLE_BOUNDS = {
    "heart_rate": (1, 254),
    "speed": (0, 65.534),
    "enhanced_speed": (0, 4294967.294),
    "cadence": (0, 254),
    "power": (0, 65534),
}
_SUMMARY_UNITS = {"heart_rate": "bpm", "speed": "m/s", "cadence": "rpm", "power": "W"}
_PACKED_SPEED_INVALID = 0xFFF / 100  # All ones in the 12-bit component, decoded to m/s.


def _utc_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        try:
            if value.utcoffset() is not None:
                return value.astimezone(UTC)
        except (OverflowError, TypeError, ValueError):
            pass
    return None


def _valid(field: str, value: Any) -> bool:
    if field == "timestamp":
        return _utc_timestamp(value) is not None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if field in _SAMPLE_BOUNDS:
        low, high = _SAMPLE_BOUNDS[field]
        return low <= value <= high
    return isinstance(value, int) or isfinite(value)


def _timer_boundaries(
    events: list[dict[str, Any]],
) -> tuple[str, list[datetime], list[str], list[str]]:
    boundaries: list[tuple[datetime, str]] = []
    limitations: list[str] = []
    unplaced = 0
    for event in events:
        kind = event.get("event")
        if kind is not None and kind != "timer" and not (type(kind) is int and kind == 0):
            continue
        stamp = _utc_timestamp(event.get("timestamp"))
        if stamp is None:
            unplaced += 1
            continue
        group = event.get("event_group")
        action = event.get("event_type")
        if type(action) is int:
            action = {
                0: "start",
                1: "stop",
                4: "stop_all",
                8: "stop_disable",
                9: "stop_disable_all",
            }.get(action)
        # Only the main timer (group zero, or no group supplied) is modeled.
        if kind is None or (group is not None and not (type(group) is int and group == 0)):
            state = "unknown"
        elif action == "start":
            state = "active"
        elif action in ("stop", "stop_all", "stop_disable", "stop_disable_all"):
            state = "paused"
        else:
            state = "unknown"
        boundaries.append((stamp, state))
        if state == "unknown" and "ambiguous_fit_timer_event" not in limitations:
            limitations.append("ambiguous_fit_timer_event")
    if unplaced:
        # An unplaced boundary could change the state anywhere in the record stream.
        return "unknown_unplaced_timer_event", [], [], [*limitations, "unplaced_fit_timer_event"]
    if not boundaries:
        return "unknown_no_timer_events_assumed_active", [], [], limitations
    # Stable timestamp sort preserves FIT message order for simultaneous boundaries.
    boundaries.sort(key=lambda boundary: boundary[0])
    return (
        "fit_timer_events",
        [stamp for stamp, _ in boundaries],
        [state for _, state in boundaries],
        limitations,
    )


def _timer_portions(
    left: datetime, right: datetime, boundaries: list[datetime], states: list[str], initial: str
) -> Iterator[tuple[str, float]]:
    position = bisect_right(boundaries, left)
    state = states[position - 1] if position else initial
    while position < len(boundaries) and boundaries[position] < right:
        boundary = boundaries[position]
        if boundary > left:
            yield state, (boundary - left).total_seconds()
        state, left = states[position], boundary
        position += 1
    yield state, (right - left).total_seconds()


class _ObservedIntervals:
    def __init__(self) -> None:
        self.durations = dict.fromkeys(_SUMMARY_UNITS, 0.0)
        self.weighted = dict.fromkeys(_SUMMARY_UNITS, 0.0)
        self.observed = self.paused = self.unknown_timer = 0.0

    def add(self, portions: Iterator[tuple[str, float]], values: dict[str, float]) -> None:
        seconds = 0.0
        for state, duration in portions:
            if state == "active":
                seconds += duration
            elif state == "paused":
                self.paused += duration
            else:
                self.unknown_timer += duration
        if seconds:
            self.observed += seconds
            for field, value in values.items():
                self.durations[field] += seconds
                self.weighted[field] += value * seconds

    def summary(self, assume_active: bool) -> dict[str, Any]:
        return {
            "observed_eligible_seconds": self.observed,
            "paused_seconds_within_short_intervals": None if assume_active else self.paused,
            "excluded_unknown_timer_seconds": self.unknown_timer,
            "fields": {
                field: {
                    "unit": unit,
                    "valid_seconds": self.durations[field],
                    "weighted_mean": self.weighted[field] / self.durations[field]
                    if self.durations[field]
                    else None,
                }
                for field, unit in _SUMMARY_UNITS.items()
            },
        }


def _lap_source_metrics(lap: dict[str, Any]) -> dict[str, dict[str, Any]]:
    metrics = {}
    for field, unit, scale in (
        ("total_distance", "m", 100),
        ("total_elapsed_time", "s", 1000),
        ("total_timer_time", "s", 1000),
    ):
        value = lap.get(field)
        # The FIT lap profile uses uint32 with an all-ones invalid sentinel.
        if not _valid(field, value) or not 0 <= value <= 0xFFFFFFFE / scale:
            value = None
        metrics[field] = {"value": value, "unit": unit}
    return metrics


def _lap_windows(
    laps: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[tuple[datetime, datetime, int]]]:
    summaries: list[dict[str, Any]] = []
    windows: list[tuple[datetime, datetime, int]] = []
    for ordinal, lap in enumerate(laps, start=1):
        source = _lap_source_metrics(lap)
        start = _utc_timestamp(lap.get("start_time"))
        end = _utc_timestamp(lap.get("timestamp"))
        # Only an absent timestamp field permits a fallback; a present invalid
        # end is not repaired. Timer time is never used as wall elapsed time.
        end_source = "timestamp" if "timestamp" in lap else "start_time_plus_total_elapsed_time"
        reason = None
        if start is None:
            reason = "missing_or_invalid_lap_start_time"
        elif "timestamp" in lap:
            if end is None:
                reason = "invalid_lap_end_timestamp"
        else:
            elapsed = source["total_elapsed_time"]["value"]
            if elapsed is not None and elapsed > 0:
                try:
                    end = start + timedelta(seconds=elapsed)
                except OverflowError:
                    pass
            if end is None:
                reason = "missing_end_and_no_valid_lap_elapsed_time"
        if start is not None and end is not None:
            if end <= start:
                reason = "lap_end_not_after_start"
            else:
                windows.append((start, end, ordinal - 1))
        summaries.append(
            {
                "ordinal": ordinal,
                "start_time": start,
                "end_time": end,
                "end_source": end_source if end is not None else None,
                "source_metrics": source,
                "pace": None,
                "pace_unavailable_reason": "not_computed",
                "observed_intervals": None,
                "unavailable_reason": reason,
            }
        )

    # Compare in time order without changing output order. If another window
    # intersects the one reaching farthest right, neither is trustworthy.
    windows.sort()
    farthest = None
    for start, end, index in windows:
        if farthest is not None and start < farthest[0]:
            for conflicting in (farthest[1], index):
                summaries[conflicting]["unavailable_reason"] = "overlapping_lap_windows"
        if farthest is None or end > farthest[0]:
            farthest = (end, index)
    return summaries, [w for w in windows if summaries[w[2]]["unavailable_reason"] is None]


def _interval_summary(
    records: list[dict[str, Any]],
    timestamps: list[datetime | None],
    events: list[dict[str, Any]],
    laps: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any], list[str], str, list[dict[str, Any]]]:
    timer_source, boundaries, states, limitations = _timer_boundaries(events)
    assume_active = timer_source == "unknown_no_timer_events_assumed_active"
    initial = "active" if assume_active else "unknown"
    activity = _ObservedIntervals()
    lap_summaries, windows = _lap_windows(laps)
    lap_intervals = {index: _ObservedIntervals() for _, _, index in windows}
    window_index = 0
    gap_seconds = backwards = missing_seconds = 0.0
    gap_count = nonmonotonic_count = missing_pairs = unknown_missing_spans = 0
    recovery_count = 0
    recovery_seconds = 0.0
    last_valid = high_watermark = timestamps[0] if timestamps else None
    for i, (left, right) in enumerate(zip(timestamps, timestamps[1:], strict=False)):
        prior_high = high_watermark
        if right is not None and (high_watermark is None or right > high_watermark):
            high_watermark = right
        if left is None or right is None:
            missing_pairs += 1
            if right is not None:  # End of a missing run: report its span, not a sample interval.
                if last_valid is not None and last_valid == prior_high and right >= last_valid:
                    missing_seconds += (right - last_valid).total_seconds()
                else:
                    unknown_missing_spans += 1
                last_valid = right
            continue
        last_valid = right
        delta = (right - left).total_seconds()
        if delta <= 0:
            nonmonotonic_count += 1
            backwards -= delta  # Magnitude of the clock reversal, not elapsed time.
            continue
        if prior_high is not None and left < prior_high:
            # Drop the whole pair, even if its right endpoint reaches new time.
            recovery_count += 1
            recovery_seconds += delta
            continue
        if delta > MAX_INTERVAL_SECONDS:
            gap_count += 1
            gap_seconds += delta
            continue
        sample = records[i]
        values = {}
        for field in _SUMMARY_UNITS:
            source = field
            if field == "speed" and _valid("enhanced_speed", sample.get("enhanced_speed")):
                source = "enhanced_speed"
            value = sample.get(source)
            if _valid(source, value):
                values[field] = value
        activity.add(_timer_portions(left, right, boundaries, states, initial), values)

        # Accepted pairs only move forward. Clip this original pair without
        # replacing its left sample or reconsidering its gap/timer eligibility.
        while window_index < len(windows):
            start, end, index = windows[window_index]
            if start >= right:
                break
            if end > left:
                lap_intervals[index].add(
                    _timer_portions(max(start, left), min(end, right), boundaries, states, initial),
                    values,
                )
            if end > right:
                break
            window_index += 1
    for index, intervals in lap_intervals.items():
        lap_summaries[index]["observed_intervals"] = intervals.summary(assume_active)
        if not intervals.observed:
            lap_summaries[index]["unavailable_reason"] = (
                "no_active_time_in_eligible_record_intervals"
                if intervals.paused or intervals.unknown_timer
                else "no_eligible_record_intervals_in_lap"
            )
        elif not any(intervals.durations.values()):
            lap_summaries[index]["unavailable_reason"] = "no_valid_samples_in_active_intervals"
    if timestamps and timestamps[-1] is None:
        unknown_missing_spans += 1
    if gap_count or nonmonotonic_count or recovery_count:
        limitations.insert(0, "timestamp_gaps_or_nonmonotonic")
    if missing_pairs or unknown_missing_spans:
        limitations.append("missing_or_invalid_record_timestamps")
    if activity.unknown_timer:
        limitations.append("unknown_fit_timer_state_excluded")
    return (
        {
            **activity.summary(assume_active),
            "excluded_gap_seconds": gap_seconds,
            "excluded_clock_reversal_seconds": backwards,
            "excluded_clock_recovery_pair_seconds": recovery_seconds,
            "excluded_bounded_missing_timestamp_seconds": missing_seconds,
        },
        {
            "gap_count": gap_count,
            "nonmonotonic_count": nonmonotonic_count,
            "clock_recovery_pair_count": recovery_count,
            "missing_timestamp_pair_count": missing_pairs,
            "missing_timestamp_spans_without_duration": unknown_missing_spans,
        },
        limitations,
        timer_source,
        lap_summaries,
    )


def review_records(
    records: list[dict[str, Any]],
    laps: list[dict[str, Any]],
    activity_id: str,
    events: list[dict[str, Any]] | None = None,
    *,
    _native_laps: list[dict[str, Any]] | None = None,
) -> Review:
    """Analyze decoded FIT records in input order, with optional FIT event messages.

    Direct callers supply native lap values in ``laps``. The decoder passes a
    separate native-only list so its flattened lap dictionaries stay unchanged.
    """
    fields: dict[str, dict[str, int]] = defaultdict(
        lambda: {"valid": 0, "missing": 0, "invalid": 0}
    )
    timestamps: list[datetime | None] = []
    for values in records:
        timestamp = _utc_timestamp(values.get("timestamp"))
        timestamps.append(timestamp)
        for name, value in values.items():
            valid = timestamp is not None if name == "timestamp" else _valid(name, value)
            fields[name]["valid" if valid else "invalid"] += 1
        for expected in (
            "timestamp",
            "heart_rate",
            "distance",
            "speed",
            "enhanced_speed",
            "cadence",
            "power",
        ):
            if expected not in values:
                fields[expected]["missing"] += 1
    summary, interval_coverage, limitations, timer_source, lap_summaries = _interval_summary(
        records, timestamps, events or [], laps if _native_laps is None else _native_laps
    )
    return Review(
        "fit",
        {
            "record_count": len(records),
            "lap_count": len(laps),
            "timestamp_gap_count": interval_coverage["gap_count"]
            + interval_coverage["nonmonotonic_count"],
            "laps": laps,
            "observed_intervals": summary,
            "lap_summaries": lap_summaries,
        },
        {
            "fields": dict(sorted(fields.items())),
            "timestamp_count": sum(stamp is not None for stamp in timestamps),
            "intervals": interval_coverage,
        },
        tuple(limitations),
        {
            "activity_id": str(activity_id),
            "original_fit": "available",
            "parser": f"fitdecode {getattr(fitdecode, '__version__', 'unknown')}",
            "interval_policy": "adjacent_original_records_left_sample_hold",
            "max_interval_seconds": MAX_INTERVAL_SECONDS,
            "timer_state": timer_source,
            "speed_source": "valid_native_enhanced_else_valid_native_speed_else_compressed_speed",
            "power_source": "fit_record_power_measurement_method_unknown",
        },
    )


def review_fit(path: Path, activity_id: str) -> Review:
    records: list[dict[str, Any]] = []
    laps: list[dict[str, Any]] = []
    native_laps: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    raw_dir = path.parent
    try:
        with _decoder_path(path, raw_dir) as candidate:
            parsed = _decode_path(candidate)
            if parsed.compatibility is not None:
                return _review_compat(parsed, activity_id)
            for frame in parsed.messages:
                if frame.name == "lap":
                    laps.append({field.name: field.value for field in frame.fields})
                    # Developer fields may reuse native names with different units.
                    # The compressed header timestamp has no field definition.
                    native_laps.append(
                        {
                            field.name: field.value
                            for field in frame.fields
                            if (field.field_def is not None and not field.field_def.is_dev)
                            or (
                                field.field_def is None
                                and field.field is fitdecode.profile.FIELD_TYPE_TIMESTAMP
                            )
                        }
                    )
                elif frame.name in ("record", "event"):
                    # Keep native enhanced speed separate from the decoder's copy
                    # derived from legacy speed. Packed speed is a legacy fallback.
                    values = {
                        field.name: None
                        if field.name == "speed" and field.value == _PACKED_SPEED_INVALID
                        else field.value
                        for field in frame.fields
                        if field.field_def is None and field.name != "enhanced_speed"
                    }
                    for field in frame.fields:
                        if field.field_def is None or field.field_def.is_dev:
                            continue
                        if (
                            field.name == "speed"
                            and not _valid("speed", field.value)
                            and _valid("speed", values.get("speed"))
                        ):
                            continue
                        values[field.name] = field.value
                    if frame.name == "record":
                        records.append(values)
                    else:
                        events.append(values)
    except FitImportError:
        raise
    except Exception as exc:
        raise FitImportError("FIT parser failed during review") from exc
    return review_records(records, laps, activity_id, events, _native_laps=native_laps)


def _review_compat(parsed: DecodedFit, activity_id: str) -> Review:
    records = [m.values for m in parsed.messages if m.name == 'record']
    laps = [m.values for m in parsed.messages if m.name == 'lap']
    events = [m.values for m in parsed.messages if m.name == 'event']
    review = review_records(records, laps, activity_id, events)
    return replace(
        review,
        limitations=(*review.limitations, *parsed.compatibility['warnings']),
        provenance={**review.provenance, 'parser': parsed.parser,
                    'compatibility': parsed.compatibility,
                    'speed_source': 'valid_native_enhanced_else_valid_native_speed'},
    )
