"""Disabled-by-default bounded due-sync orchestration with process locking."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from .locks import ProcessLocked, exclusive_lock


class Scheduler:
    def __init__(self, store, lock_path, clock=lambda: datetime.now(UTC)):
        self.store, self.lock_path, self.clock = store, lock_path, clock

    def set_enabled(self, provider: str, enabled: bool) -> None:
        with self.store.connection() as db:
            db.execute(
                """INSERT INTO sync_attempts(provider, enabled, checkpoint_json)
                VALUES (?, ?, '{}')
                ON CONFLICT(provider) DO UPDATE SET enabled=excluded.enabled""",
                (provider, int(enabled)),
            )

    def run_due(
        self, jobs: dict[str, callable], interval: timedelta = timedelta(hours=1)
    ) -> dict[str, str]:
        now = self.clock()
        outcome = {}
        try:
            with exclusive_lock(self.lock_path):
                with self.store.connection() as db:
                    rows = db.execute("SELECT * FROM sync_attempts WHERE enabled=1").fetchall()
                for row in rows:
                    provider = row["provider"]
                    due_values = (row["next_due_at"], row["retry_after_at"])
                    future = [
                        datetime.fromisoformat(value)
                        for value in due_values
                        if value and datetime.fromisoformat(value) > now
                    ]
                    if future:
                        outcome[provider] = "not_due"
                        continue
                    if provider not in jobs:
                        outcome[provider] = "not_configured"
                        continue
                    try:
                        jobs[provider]()
                        outcome[provider] = "ok"
                        with self.store.connection() as db:
                            db.execute(
                                """UPDATE sync_attempts
                                SET next_due_at=?, retry_after_at=NULL
                                WHERE provider=?""",
                                ((now + interval).isoformat(), provider),
                            )
                    except Exception:
                        outcome[provider] = "failed"
                        with self.store.connection() as db:
                            db.execute(
                                "UPDATE sync_attempts SET retry_after_at=? WHERE provider=?",
                                ((now + timedelta(minutes=5)).isoformat(), provider),
                            )
        except ProcessLocked:
            return {"sync": "locked"}
        return outcome
