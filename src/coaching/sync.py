"""Disabled-by-default bounded due-sync orchestration with process locking."""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from .locks import ProcessLocked, exclusive_lock
from .strava import StravaRateLimitError


class Scheduler:
    """Serialize provider callbacks without holding a SQLite transaction over I/O."""

    PROVIDERS = ("coros", "strava")
    RETRY_BASE = timedelta(minutes=5)
    RETRY_MAX = timedelta(hours=1)

    def __init__(self, store, lock_path, clock: Callable[[], datetime] | None = None):
        self.store, self.lock_path = store, lock_path
        self.clock = clock or (lambda: datetime.now(UTC))

    def _ensure_state(self, db):
        columns = {row[1] for row in db.execute("PRAGMA table_info(sync_attempts)")}
        for name, definition in {
            "retry_count": "INTEGER NOT NULL DEFAULT 0",
            "last_started_at": "TEXT",
            "last_outcome": "TEXT",
        }.items():
            if name not in columns:
                db.execute(f"ALTER TABLE sync_attempts ADD COLUMN {name} {definition}")

    def set_enabled(self, provider: str, enabled: bool):
        if provider not in self.PROVIDERS:
            raise ValueError("unsupported sync provider")
        with exclusive_lock(self.lock_path), self.store.connection() as db:
            self._ensure_state(db)
            db.execute(
                """INSERT INTO sync_attempts(provider,enabled,checkpoint_json) VALUES (?,?,'{}')
                ON CONFLICT(provider) DO UPDATE SET enabled=excluded.enabled""",
                (provider, int(enabled)),
            )

    def status(self):
        with exclusive_lock(self.lock_path), self.store.connection() as db:
            self._ensure_state(db)
            rows = db.execute(
                """SELECT provider,enabled,next_due_at,retry_after_at,retry_count,
                last_started_at,last_outcome FROM sync_attempts ORDER BY provider"""
            ).fetchall()
        return {row["provider"]: {**dict(row), "enabled": bool(row["enabled"])} for row in rows}

    def run_due(self, jobs: dict[str, Callable], interval=timedelta(hours=1)):
        if interval <= timedelta(0):
            raise ValueError("sync interval must be positive")
        now = self.clock()
        outcome = {}
        try:
            with exclusive_lock(self.lock_path):
                with self.store.connection() as db:
                    self._ensure_state(db)
                    rows = db.execute(
                        "SELECT * FROM sync_attempts WHERE enabled=1 ORDER BY provider"
                    ).fetchall()
                for row in rows:
                    provider = row["provider"]
                    if any(
                        value and datetime.fromisoformat(value) > now
                        for value in (row["next_due_at"], row["retry_after_at"])
                    ):
                        outcome[provider] = "not_due"
                        continue
                    if provider not in jobs or provider not in self.PROVIDERS:
                        outcome[provider] = "not_configured"
                        continue
                    with self.store.connection() as db:
                        db.execute(
                            "UPDATE sync_attempts SET last_started_at=?,last_outcome='running' "
                            "WHERE provider=?",
                            (now.isoformat(), provider),
                        )
                    try:
                        checkpoint = jobs[provider]()
                        if checkpoint is not None and not isinstance(checkpoint, dict):
                            raise TypeError("sync checkpoint must be a dictionary")
                        encoded = (
                            json.dumps(checkpoint, sort_keys=True)
                            if checkpoint is not None
                            else None
                        )
                        with self.store.connection() as db:
                            db.execute(
                                """UPDATE sync_attempts SET next_due_at=?,retry_after_at=NULL,
                                retry_count=0,last_outcome='ok',
                                checkpoint_json=COALESCE(?,checkpoint_json) WHERE provider=?""",
                                ((now + interval).isoformat(), encoded, provider),
                            )
                        outcome[provider] = "ok"
                    except Exception as exc:
                        count = int(row["retry_count"] or 0) + 1
                        delay = min(self.RETRY_BASE * 2 ** min(count - 1, 8), self.RETRY_MAX)
                        # Provider cooldown starts when the failed callback ends,
                        # not when the batch began (other jobs may have taken time).
                        failed_at = max(now, self.clock())
                        try:
                            retry_at = failed_at + delay
                        except OverflowError:
                            retry_at = datetime.max.replace(tzinfo=UTC)
                        if isinstance(exc, StravaRateLimitError):
                            seconds = exc.retry_after_seconds
                            if (
                                type(seconds) in (int, float)
                                and math.isfinite(seconds)
                                and seconds >= 0
                            ):
                                try:
                                    retry_at = max(retry_at, failed_at + timedelta(seconds=seconds))
                                except OverflowError:
                                    # Never shorten an unrepresentably long cooldown.
                                    retry_at = datetime.max.replace(tzinfo=UTC)
                        with self.store.connection() as db:
                            db.execute(
                                """UPDATE sync_attempts SET retry_after_at=?,retry_count=?,
                                last_outcome='failed' WHERE provider=?""",
                                (retry_at.isoformat(), count, provider),
                            )
                        outcome[provider] = "failed"
        except ProcessLocked:
            return {"sync": "locked"}
        return outcome
