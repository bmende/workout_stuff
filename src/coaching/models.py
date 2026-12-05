"""Stable data contracts. Storage uses SI units and UTC timestamps."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

Provider = Literal["strava", "coros", "local_fit"]


@dataclass(frozen=True)
class SourceRecord:
    provider: Provider
    external_id: str
    sport: str | None
    started_at: datetime | None
    distance_m: float | None
    payload: dict[str, Any]


@dataclass(frozen=True)
class OriginalFile:
    sha256: str
    path: str
    source: str
    acquired_at: datetime
    parser_version: str | None


@dataclass(frozen=True)
class Review:
    kind: Literal["fit", "strava_stream", "limited"]
    metrics: dict[str, Any]
    coverage: dict[str, Any]
    limitations: tuple[str, ...]
    provenance: dict[str, Any]
