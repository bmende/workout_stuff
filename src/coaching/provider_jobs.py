"""Bounded provider callbacks; Scheduler owns the exclusive writer lock."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta

from .coros_commands import (
    CorosCommandError,
    CorosCommands,
    CorosFitQuotaExceeded,
)
from .coros_connection import CorosConnectionError, invoke_coros_operation
from .coros_fit import fetch_selected_fit
from .downloads import DownloadError
from .fit import FitImportError
from .live_fit import verified_completion
from .oauth import TokenStore
from .strava import StravaClient
from .strava_commands import sync_strava


def acquire_coros_fits(commands, activities, *, now):
    """Process a bounded direct-delivery queue under the scheduler's writer lock.

    Retry reservations survive interruption. Only known run/cycling sport codes
    are eligible; matching a local import never implies source identity.
    """
    counts = dict(attempted=0, downloaded=0, failed=0, skipped=0, quota_blocked=False)
    pairs = sorted(
        {
            (p["labelId"], p["sportType"])
            for p in activities
            if p["sportType"] in {100, 101, 102, 103, 200}
        }
    )
    for label_id, sport in pairs:
        if verified_completion(commands, {"labelId": label_id, "sportType": sport}):
            counts["skipped"] += 1
            continue
        retry_key = f"coros:scheduled_fit:{label_id}:{sport}"
        retry = commands.store.get_state(retry_key) or {}
        attempts = retry.get("attempts", 0)
        if attempts >= 5 or retry.get("retry_after", 0) > now:
            counts["skipped"] += 1
            continue
        if counts["attempted"] >= 2:
            break
        attempts += 1
        commands.store.set_state(
            retry_key,
            {
                "attempts": attempts,
                "status": "requested",
                "retry_after": now + min(300 * 2 ** (attempts - 1), 3600),
            },
        )
        counts["attempted"] += 1
        try:
            commands.select(label_id, sport)
            result = fetch_selected_fit(commands, direct=True)
        except CorosFitQuotaExceeded:
            # The command is authoritative: no provider request was admitted.
            # Restore the prior reservation even when scheduler/wall clocks differ.
            commands.store.set_state(retry_key, retry)
            counts["attempted"] -= 1
            counts["quota_blocked"] = True
            break
        except (CorosCommandError, CorosConnectionError, DownloadError, FitImportError):
            commands.store.set_state(
                retry_key,
                {
                    "attempts": attempts,
                    "status": "exhausted" if attempts >= 5 else "retry",
                    "retry_after": now + min(300 * 2 ** (attempts - 1), 3600),
                },
            )
            counts["failed"] += 1
        else:
            if result["status"] not in {"downloaded", "already_downloaded"}:
                raise CorosCommandError("unexpected FIT acquisition outcome")
            commands.store.set_state(retry_key, {"attempts": attempts, "status": "downloaded"})
            counts["downloaded"] += 1
    return counts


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
            now = clock()
            end = now.date()
            commands = CorosCommands(
                settings.data_dir,
                store,
                lambda operation: invoke_coros_operation(
                    settings.data_dir, operation, timeout_seconds=60
                ),
                writer_locked=True,
            )
            activities = commands.history(end - timedelta(days=6), end, limit=20)
            return {
                "summaries": len(activities),
                "window_days": 7,
                "fit_acquisition": acquire_coros_fits(commands, activities, now=now.timestamp()),
            }

        jobs["coros"] = coros
    return jobs
