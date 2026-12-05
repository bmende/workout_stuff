"""Strict, reproducible analysis for Strava stream responses."""

from __future__ import annotations

import math

from .models import Review


def review_strava_streams(streams: list[dict], activity_id: str) -> Review:
    raw = {str(s.get("type")): s for s in streams if s.get("type")}
    codes: list[str] = []
    coverage: dict = {"stream_keys": sorted(raw), "fields": {}}
    time_stream = raw.get("time")
    times: list[float] = []
    if not time_stream:
        codes.append("missing_time_stream")
    else:
        values = time_stream.get("data")
        if not isinstance(values, list):
            codes.append("invalid_time_stream")
        else:
            invalid = sum(
                not isinstance(v, (int, float))
                or isinstance(v, bool)
                or not math.isfinite(v)
                or v < 0
                for v in values
            )
            monotonic = invalid == 0 and all(
                values[i] > values[i - 1] for i in range(1, len(values))
            )
            coverage["fields"]["time"] = {
                "total": len(values),
                "valid": len(values) - invalid,
                "invalid": invalid,
            }
            if not monotonic:
                codes.append("non_monotonic_or_invalid_time")
            else:
                times = [float(v) for v in values]
    metrics: dict = {"elapsed_s": times[-1] - times[0] if len(times) >= 2 else None}
    for key, stream in raw.items():
        values = stream.get("data")
        if not isinstance(values, list):
            coverage["fields"][key] = {"total": 0, "valid": 0, "invalid": 0}
            codes.append(f"invalid_{key}_data")
            continue
        invalid = sum(
            not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v)
            for v in values
        )
        coverage["fields"][key] = {
            "total": len(values),
            "valid": len(values) - invalid,
            "invalid": invalid,
            "series_type": stream.get("series_type"),
            "original_size": stream.get("original_size"),
        }
        if key != "time" and times:
            compatible = len(values) == len(times) and stream.get(
                "series_type", "time"
            ) == time_stream.get("series_type", "time")
            if not compatible:
                codes.append(f"unaligned_{key}")
            elif invalid:
                codes.append(f"invalid_samples_{key}")
            else:
                metrics[f"{key}_sample_count"] = len(values)
    return Review(
        "strava_stream",
        metrics,
        coverage,
        tuple(sorted(set(codes))),
        {"provider": "strava", "activity_id": str(activity_id), "original_fit": "unavailable"},
    )
