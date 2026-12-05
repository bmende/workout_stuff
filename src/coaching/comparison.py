"""Private provenance-only stream/FIT fidelity comparison; never links candidates automatically."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from .models import Review


def comparison_report(
    *,
    strava_id: str,
    coros_label_id: str,
    stream: Review,
    fit: Review | None,
    acquired_at: datetime | None = None,
) -> dict:
    if not strava_id or not coros_label_id:
        raise ValueError("explicit user-confirmed IDs are required")
    at = (acquired_at or datetime.now(UTC)).isoformat()
    return {
        "version": 1,
        "acquired_at": at,
        "links": {
            "strava_activity_id": strava_id,
            "coros_label_id": coros_label_id,
            "confirmed": True,
        },
        "stream": {
            "coverage": stream.coverage,
            "limitations": list(stream.limitations),
            "provenance": stream.provenance,
        },
        "fit": None
        if fit is None
        else {
            "coverage": fit.coverage,
            "limitations": list(fit.limitations),
            "provenance": fit.provenance,
        },
        "comparison_status": "incomplete_no_fit" if fit is None else "available",
        "raw_samples_excluded": True,
    }


def write_report(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    path.chmod(0o600)
