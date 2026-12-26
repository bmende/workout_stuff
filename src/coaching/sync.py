"""Disabled-by-default bounded due-sync orchestration with process locking."""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from .locks import ProcessLocked, exclusive_lock
from .strava import StravaRateLimitError


def _provider_report(provider, checkpoint):
    # Acquisition services construct safe reports; legacy checkpoints are not reports.
    required = {"strava": {"coverage", "queue"}, "coros": {"coverage", "fit_acquisition"}}
    if (
        provider in required and isinstance(checkpoint, dict)
        and checkpoint.get("provider") == provider and required[provider] <= checkpoint.keys()
    ):
        return checkpoint
    return None


class _ReportedFailure(RuntimeError):
    """Route a returned provider failure through the ordinary retry path."""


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
                last_started_at,last_outcome,checkpoint_json FROM sync_attempts ORDER BY provider"""
            ).fetchall()
        # An absent scheduling row means disabled, not an unsupported provider.
        # Supply display defaults without inserting or enabling anything.
        status = {
            provider: {
                "provider": provider, "enabled": False, "configured": False,
                "next_due_at": None, "retry_after_at": None, "retry_count": 0,
                "last_started_at": None, "last_outcome": None,
            }
            for provider in self.PROVIDERS
        }
        for row in rows:
            item = dict(row)
            checkpoint = json.loads(item.pop("checkpoint_json"))
            report = _provider_report(row["provider"], checkpoint)
            if report is not None:
                item["report"] = report
            status[row["provider"]] = {
                **item, "enabled": bool(item["enabled"]), "configured": True,
            }
        return status

    def run_due(
        self, jobs: dict[str, Callable], interval=timedelta(hours=1), *, include_reports=False,
    ):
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
                from .match_work import defer_callback_matching, sync_matching

                attempted = []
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
                    encoded = report = None
                    try:
                        with defer_callback_matching(self.store):
                            checkpoint = jobs[provider]()
                        if checkpoint is not None and not isinstance(checkpoint, dict):
                            raise TypeError("sync checkpoint must be a dictionary")
                        encoded = (
                            json.dumps(checkpoint, sort_keys=True)
                            if checkpoint is not None
                            else None
                        )
                        report = _provider_report(provider, checkpoint)
                        if report is not None and report.get("provider_failure"):
                            raise _ReportedFailure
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
                        if isinstance(exc, _ReportedFailure):
                            until = report.get("cooldown_until")
                            if type(until) in (int, float) and math.isfinite(until):
                                try:
                                    retry_at = max(retry_at, datetime.fromtimestamp(until, UTC))
                                except (OverflowError, OSError, ValueError):
                                    retry_at = datetime.max.replace(tzinfo=UTC)
                        with self.store.connection() as db:
                            db.execute(
                                """UPDATE sync_attempts SET retry_after_at=?,retry_count=?,
                                last_outcome='failed',
                                checkpoint_json=COALESCE(?,checkpoint_json) WHERE provider=?""",
                                (retry_at.isoformat(), count, encoded, provider),
                            )
                        outcome[provider] = "failed"
                    attempted.append((provider, outcome[provider], report))
                    if include_reports and report is not None:
                        outcome[provider] = {"outcome": outcome[provider], "report": report}
                local = sync_matching(self.store)
                from .auto_link import after_sync
                from .sync_outcome import qualify

                automatic = after_sync(self.store, local, qualify(attempted))
                if include_reports and automatic['enabled'] is True:
                    outcome['automatic_linking'] = automatic
                if include_reports and (local.get('admitted') or local.get('more')
                                        or local.get('stop')):
                    outcome['matching'] = local
        except ProcessLocked:
            return {'sync': 'locked', 'matching': {'stop': 'locked'}} if include_reports else {
                'sync': 'locked',
            }
        return outcome
