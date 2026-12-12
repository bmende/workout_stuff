"""Bounded provider callbacks; Scheduler owns the exclusive writer lock."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta

from .coros_commands import CorosCommands
from .coros_connection import invoke_coros_operation
from .coros_queue import sync_coros
from .oauth import TokenStore
from .strava import StravaClient
from .strava_commands import sync_strava


def provider_jobs(settings, store, *, clock=lambda: datetime.now(UTC)):
    """Construct lazy callbacks without contacting providers or enabling anything."""
    jobs = {}
    if settings.strava_client_id and settings.strava_client_secret:

        def strava():
            end = clock()
            client = StravaClient(
                settings.strava_client_id,
                settings.strava_client_secret,
                TokenStore(settings.token_path),
            )
            result = sync_strava(
                client,
                store,
                after=end - timedelta(days=7),
                before=end,
                per_page=20,
                max_pages=1,
                lock=nullcontext,
                scheduled=True,
            )
            return {**result, "summaries": result["persisted"], "window_days": 7}

        jobs["strava"] = strava

    if (settings.data_dir / "tokens" / "coros-mcp.json").exists():

        def coros():
            end = clock().date()
            commands = CorosCommands(
                settings.data_dir,
                store,
                lambda operation: invoke_coros_operation(
                    settings.data_dir, operation, timeout_seconds=30,
                ),
                writer_locked=True,
                clock=lambda: clock().timestamp(),
            )
            result = sync_coros(commands, start=end - timedelta(days=6), end=end)
            return {**result, "window_days": 7}

        jobs["coros"] = coros
    return jobs
