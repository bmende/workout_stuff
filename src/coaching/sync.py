"""Disabled-by-default bounded due-sync orchestration with process locking."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from .locks import ProcessLocked, exclusive_lock


class Scheduler:
    """Run the small, explicitly enabled set of provider synchronization jobs.

    Jobs may return a JSON-compatible checkpoint dictionary.  A return value of
    ``None`` remains supported for existing callers.  Provider state is kept in
    ``sync_attempts`` so it remains available after a process restart.
    """

    PROVIDERS = ("coros", "strava")
    RETRY_BASE = timedelta(minutes=5)
    RETRY_MAX = timedelta(hours=1)

    def __init__(self, store, lock_path, clock: Callable[[], datetime] | None = None):
        self.store, self.lock_path = store, lock_path
        self.clock = clock or (lambda: datetime.now(UTC))

    def _ensure_state(self, db) -> None:
        """Add scheduler columns without changing the central storage migration."""
        columns = {row[1] for row in db.execute("PRAGMA table_info(sync_attempts)")}
        if not columns:
            db.execute(
                """CREATE TABLE IF NOT EXISTS sync_attempts (
                    provider TEXT PRIMARY KEY,
                    next_due_at TEXT,
                    retry_after_at TEXT,
                    checkpoint_json TEXT NOT NULL DEFAULT '{}',
                    enabled INTEGER NOT NULL DEFAULT 0,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_started_at TEXT,
                    last_outcome TEXT
                )"""
            )
            columns = {row[1] for row in db.execute("PRAGMA table_info(sync_attempts)")}
        additions = {
            "retry_count": "INTEGER NOT NULL DEFAULT 0",
            "last_started_at": "TEXT",
            "last_outcome": "TEXT",
        }
        for name, definition in additions.items():
            if name not in columns:
                db.execute(f"ALTER TABLE sync_attempts ADD COLUMN {name} {definition}")

    def _check_provider(self, provider: str) -> None:
        if provider not in self.PROVIDERS:
            raise ValueError(f"unsupported sync provider: {provider}")

    def set_enabled(self, provider: str, enabled: bool) -> None:
        self._check_provider(provider)
        with exclusive_lock(self.lock_path):
            with self.store.connection() as db:
                self._ensure_state(db)
                db.execute(
                    """INSERT INTO sync_attempts(provider, enabled, checkpoint_json)
                    VALUES (?, ?, '{}')
                    ON CONFLICT(provider) DO UPDATE SET enabled=excluded.enabled""",
                    (provider, int(enabled)),
                )

    def status(self) -> dict[str, dict[str, object]]:
        """Return stable, bounded provider state without exposing checkpoint contents."""
        with exclusive_lock(self.lock_path):
            with self.store.connection() as db:
                self._ensure_state(db)
                rows = db.execute(
                    """SELECT provider, enabled, next_due_at, retry_after_at,
                              retry_count, last_started_at, last_outcome
                       FROM sync_attempts WHERE provider IN (?, ?)
                       ORDER BY provider""",
                    self.PROVIDERS,
                ).fetchall()
        return {
            row["provider"]: {
                "enabled": bool(row["enabled"]),
                "next_due_at": row["next_due_at"],
                "retry_after_at": row["retry_after_at"],
                "retry_count": row["retry_count"],
                "last_started_at": row["last_started_at"],
                "last_outcome": row["last_outcome"],
            }
            for row in rows
        }

    def run_due(
        self, jobs: dict[str, Callable[[], dict | None]], interval: timedelta = timedelta(hours=1)
    ) -> dict[str, str]:
        now = self.clock()
        outcome: dict[str, str] = {}
        try:
            # Hold one lock for selection and every callback.  This prevents a
            # manual enable/disable operation from overlapping a synchronization.
            with exclusive_lock(self.lock_path):
                with self.store.connection() as db:
                    self._ensure_state(db)
                    rows = db.execute(
                        """SELECT * FROM sync_attempts WHERE enabled=1
                           ORDER BY CASE provider
                               WHEN 'coros' THEN 0 WHEN 'strava' THEN 1 ELSE 2 END,
                               provider"""
                    ).fetchall()
                    for row in rows:
                        provider = row["provider"]
                        due_values = (row["next_due_at"], row["retry_after_at"])
                        if any(
                            value and datetime.fromisoformat(value) > now for value in due_values
                        ):
                            outcome[provider] = "not_due"
                            continue
                        if provider not in jobs:
                            outcome[provider] = "not_configured"
                            continue

                        started = now.isoformat()
                        db.execute(
                            """UPDATE sync_attempts
                               SET last_started_at=?, last_outcome=? WHERE provider=?""",
                            (started, "running", provider),
                        )
                        try:
                            checkpoint = jobs[provider]()
                            if checkpoint is not None and not isinstance(checkpoint, dict):
                                raise TypeError("sync job checkpoint must be a dictionary")
                            db.execute(
                                """UPDATE sync_attempts
                                   SET next_due_at=?, retry_after_at=NULL,
                                       retry_count=0, last_outcome=?,
                                       checkpoint_json=COALESCE(?, checkpoint_json)
                                   WHERE provider=?""",
                                (
                                    (now + interval).isoformat(),
                                    "ok",
                                    (
                                        json.dumps(checkpoint, sort_keys=True)
                                        if checkpoint is not None
                                        else None
                                    ),
                                    provider,
                                ),
                            )
                            outcome[provider] = "ok"
                        except Exception:
                            retry_count = int(row["retry_count"] or 0) + 1
                            delay = min(self.RETRY_BASE * (2 ** (retry_count - 1)), self.RETRY_MAX)
                            db.execute(
                                """UPDATE sync_attempts
                                   SET retry_after_at=?, retry_count=?, last_outcome=?
                                   WHERE provider=?""",
                                ((now + delay).isoformat(), retry_count, "failed", provider),
                            )
                            outcome[provider] = "failed"
        except ProcessLocked:
            return {"sync": "locked"}
        return outcome
