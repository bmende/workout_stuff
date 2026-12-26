"""Command-line interface; data mutations take the shared exclusive lock."""

from __future__ import annotations

import argparse
import getpass
import hashlib
import json
import math
import os
import re
import stat
import sys
import tempfile
import unicodedata
import webbrowser
from datetime import UTC, datetime
from pathlib import Path
from sqlite3 import Error as SQLiteError
from zoneinfo import ZoneInfo

from .authorization import AuthorizationError, authorize_strava
from .config import ConfigurationError, Settings, configure_strava_credentials
from .fit import MAX_FIT_BYTES, FitImportError, import_fit, review_fit
from .locks import ProcessLocked, exclusive_lock
from .match_cli import add_arguments as add_match_arguments
from .match_cli import run as run_match_command
from .oauth import TokenStore
from .privacy import main as check_private_artifacts
from .storage import INVENTORY_DEFAULT_LIMIT, INVENTORY_MAX_LIMIT, Store
from .sync import Scheduler

_INVENTORIES = {
    "activities": ("canonical activities", Store.list_activities),
    "sources": ("source records", Store.list_sources),
    "files": ("original files", Store.list_files),
}


def _inventory_limit(value: str) -> int:
    limit = int(value)
    if not 1 <= limit <= INVENTORY_MAX_LIMIT:
        raise argparse.ArgumentTypeError(f"limit must be from 1 to {INVENTORY_MAX_LIMIT}")
    return limit


def _inventory_offset(value: str) -> int:
    offset = int(value)
    if offset < 0:
        raise argparse.ArgumentTypeError("offset must be non-negative")
    return offset


class _CommandChoices(dict):
    """Keep compatibility lookups while advertising only current commands.

    argparse uses membership/indexing to dispatch and iteration to format choices
    in help and invalid-command errors.
    """

    def __iter__(self):
        return (name for name in super().__iter__() if name not in self.hidden)

    def __init__(self, choices, hidden):
        super().__init__(choices)
        self.hidden = hidden


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        prog="coaching", description="Private local activity review",
        epilog="Matches list/show/confirm and review-activity show tables by default; "
               "use --json for JSON output.",
    )
    result.add_argument(
        "--data-dir", type=Path, help="private data directory (default: COACHING_DATA_DIR)"
    )
    sub = result.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="create private data directory and SQLite schema")
    status = sub.add_parser("status", help="show local status; verify providers only on request")
    status.add_argument("--verify", action="store_true", help="run read-only provider checks")
    status.add_argument("--provider", choices=("strava", "coros"), help="verify only this provider")
    add_match_arguments(sub)
    from .weekly_cli import add_arguments as add_weekly_arguments

    add_weekly_arguments(sub)
    from .recovery import add_arguments as add_recovery_arguments

    add_recovery_arguments(sub)
    fit_import = sub.add_parser("import-fit", help="import an explicit local FIT or FIT.GZ file")
    fit_import.add_argument("path", type=Path)
    fit_review = sub.add_parser("review-fit", help="review a stored original FIT by SHA-256")
    fit_review.add_argument("sha256")
    fit_review.add_argument("--text", action="store_true", help="show a readable summary")
    sub.add_parser("totals", help="show explicitly linked canonical activity totals")
    sync_enable = sub.add_parser(
        "sync-enable", help="enable a provider for externally scheduled sync"
    )
    sync_enable.add_argument("provider", choices=("strava", "coros"))
    sync_disable = sub.add_parser("sync-disable", help="disable provider scheduled sync")
    sync_disable.add_argument("provider", choices=("strava", "coros"))
    sub.add_parser("sync-run-due", help="perform due enabled syncs; requires configured providers")
    strava_authorize = sub.add_parser(
        "strava-authorize", help="open Strava read-only OAuth consent in a browser"
    )
    strava_authorize.add_argument(
        "--print-url", action="store_true", help="print consent URL instead of opening a browser"
    )
    strava_authorize.add_argument(
        "--configure",
        action="store_true",
        help="review and optionally replace Strava application credentials before authorization",
    )
    for name in ("strava-activities", "strava-sync", "strava-reconcile"):
        is_sync = name != "strava-activities"
        command = sub.add_parser(
            name,
            help="acquire Strava activity components" if is_sync else "query Strava summaries",
        )
        command.add_argument("--start", required=is_sync, help="inclusive UTC date YYYY-MM-DD")
        command.add_argument("--end", required=is_sync, help="inclusive UTC date YYYY-MM-DD")
        command.add_argument(
            "--limit",
            type=int,
            default=20 if is_sync else 10,
            help=("activities per page" if is_sync else "total activities")
            + " (default: %(default)s)",
        )
        command.add_argument("--pages", type=int, default=1, help="page cap (default: %(default)s)")
        if is_sync:
            command.add_argument("--max-requests", type=int, default=60)
    drain = sub.add_parser("strava-drain", help="acquire due Strava components without discovery")
    drain.add_argument("--max-requests", type=int, default=60)
    for action, help_text in (
        ("refresh", "refetch selected completed Strava components"),
        ("reset", "locally requeue selected terminal Strava component failures"),
    ):
        maintenance = sub.add_parser(f"strava-{action}", help=help_text)
        maintenance.add_argument("--source-id", type=int, action="append", required=True,
                                 help="local source ID from sources list; repeat up to 20 times")
        maintenance.add_argument("--component", choices=("detail", "streams"), action="append",
                                 required=True, help="repeat to select both components")
        if action == "refresh":
            maintenance.add_argument("--max-requests", type=int, default=60)
    detail = sub.add_parser("strava-activity", help="query one Strava activity")
    detail.add_argument("activity_id")
    streams = sub.add_parser("strava-streams", help="query selected Strava activity streams")
    streams.add_argument("activity_id")
    streams.add_argument("--keys", default="time,distance,altitude,heartrate,watts")
    sub.add_parser("coros-connect", help="show documented COROS MCP connection guidance")
    coros_authorize = sub.add_parser(
        "coros-authorize", help="authorize COROS interactively and discover MCP tools"
    )
    coros_authorize.add_argument(
        "--print-url", action="store_true", help="print consent URL instead of opening a browser"
    )
    coros_history = sub.add_parser("coros-activities", help="bounded COROS history query")
    coros_history.add_argument("--start", required=True, help="inclusive date YYYY-MM-DD")
    coros_history.add_argument("--end", required=True, help="inclusive date YYYY-MM-DD")
    coros_history.add_argument("--limit", type=int, default=20)
    coros_history.add_argument("--sport", type=int, action="append")
    coros_sync = sub.add_parser('coros-sync', parents=[coros_history], add_help=False)
    coros_sync.add_argument('--max-attempts', type=int, default=5)
    coros_drain = sub.add_parser('coros-drain', help='process due COROS FIT jobs without discovery')
    coros_drain.add_argument('--max-attempts', type=int, default=5)
    coros_select = sub.add_parser("coros-select", help="select an exact known COROS activity pair")
    coros_select.add_argument("label_id")
    coros_select.add_argument("sport_type", type=int)
    sub.add_parser("coros-detail", help="fetch selected COROS activity details privately")
    sub.add_parser("coros-laps", help="fetch selected COROS lap data privately")
    fit_fetch = sub.add_parser("coros-fetch-fit", help="fetch one selected COROS-provided FIT")
    fit_fetch.add_argument("--url-delivery", action="store_true")
    fit_fetch.add_argument(
        "--approved-host", action="append", default=[], help="exact officially verified FIT host"
    )
    coros_tools = sub.add_parser(
        "coros-tools", help="discover COROS tool schemas using stored authorization only"
    )
    for command in (coros_authorize, coros_tools):
        command.add_argument(
            "--endpoint",
            default="https://mcp.coros.com/mcp",
            help="documented COROS MCP endpoint (regional endpoints must be selected explicitly)",
        )
    sub.add_parser("check-private-artifacts", help="fail on private Git candidate paths")
    # Share argument definitions and handlers with the compatibility spellings.
    legacy = dict(sub.choices)
    for provider, actions in {
        "strava": ("authorize", "activities", "activity", "streams", "sync", "drain",
                  "refresh", "reset", "reconcile"),
        "coros": (
            "authorize", "activities", "activity", "laps", "fetch-fit", "tools", "sync", "drain",
        ),
    }.items():
        group = sub.add_parser(
            provider, help=f"{provider.upper()} authorization and activity commands"
        )
        children = group.add_subparsers(dest="provider_action", required=True)
        for action in actions:
            old_action = "detail" if provider == "coros" and action == "activity" else action
            old_name = f"{provider}-{old_action}"
            child = children.add_parser(action, parents=[legacy[old_name]], add_help=False)
            child.set_defaults(command=old_name)
            if provider == "coros" and action in {"activity", "laps", "fetch-fit"}:
                child.add_argument("label_id", help="activity ID returned by COROS history")
                child.add_argument("--sport-type", type=int, required=True)
                child.set_defaults(explicit_coros_pair=True)
        if provider == 'coros':
            from .coros_maintenance_cli import add_arguments

            add_arguments(children)
    sync_group = sub.add_parser("sync", help="control externally scheduled acquisition")
    sync_actions = sync_group.add_subparsers(dest="sync_action", required=True)
    for action in ("enable", "disable", "run-due"):
        old_name = f"sync-{action}"
        child = sync_actions.add_parser(action, parents=[legacy[old_name]], add_help=False)
        child.set_defaults(command=old_name)
    sync_status = sync_actions.add_parser("status", help="show persisted scheduling state")
    sync_status.set_defaults(command="sync-status")
    for name, (label, _) in _INVENTORIES.items():
        group = sub.add_parser(name, help=f"inspect local {label}")
        actions = group.add_subparsers(dest="inventory_action", required=True)
        listing = actions.add_parser("list", help=f"list local {label} without provider calls")
        listing.add_argument(
            "--limit",
            type=_inventory_limit,
            default=INVENTORY_DEFAULT_LIMIT,
            help=f"maximum rows (1–{INVENTORY_MAX_LIMIT}, default: %(default)s)",
        )
        listing.add_argument(
            "--offset", type=_inventory_offset, default=0, help="skip this many rows"
        )
        listing.add_argument("--json", action="store_true", help="emit a JSON array with UTC times")
    hidden = {name for name in legacy if name.startswith(("strava-", "coros-", "sync-"))}
    # argparse has no public facility for accepted-but-hidden subcommands.
    sub._choices_actions[:] = [
        action for action in sub._choices_actions if action.dest not in hidden
    ]
    choices = _CommandChoices(sub.choices, hidden)
    sub.choices = sub._name_parser_map = choices
    return result


def _local_inventory_time(value: str | None, timezone: ZoneInfo) -> str:
    if not value:
        return "—"
    try:
        when = datetime.fromisoformat(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return when.astimezone(timezone).isoformat(sep=" ", timespec="seconds")
    except (ValueError, OverflowError):
        return "—"


def _inventory_text(value: object) -> str:
    return "".join(
        (f"\\u{ord(char):04x}" if ord(char) <= 0xFFFF else f"\\U{ord(char):08x}")
        if unicodedata.category(char) in {"Cc", "Cf"}
        else char
        for char in str(value)
    )


def _inventory_distance(value: object) -> str:
    if isinstance(value, bool):
        return "—"
    try:
        metres = float(value)
    except (TypeError, ValueError, OverflowError):
        return "—"
    return f"{metres:,.0f} m" if math.isfinite(metres) and metres >= 0 else "—"


def _print_inventory(args: argparse.Namespace, store: Store, timezone: ZoneInfo) -> None:
    label, listing = _INVENTORIES[args.command]
    rows = listing(store, limit=args.limit, offset=args.offset)
    if args.json:
        print(json.dumps(rows, sort_keys=True))
        return
    if not rows:
        print(f"No {label} on this page.")
        return
    print(f"Local {label} (times in {timezone.key}):")
    for row in rows:
        if args.command == "files":
            acquired = _local_inventory_time(row["acquired_at"], timezone)
            parser_version = _inventory_text(row["parser_version"] or "unknown")
            print(
                f"  {_inventory_text(row['sha256'])}  {_inventory_text(row['source'])}  "
                f"{row['bytes']} bytes  acquired: {acquired}  parser: {parser_version}"
            )
            continue
        started = _local_inventory_time(row["started_at_utc"], timezone)
        distance = _inventory_distance(row["distance_m"])
        if args.command == "activities":
            sport_class = _inventory_text(row["sport_class"])
            print(f"  activity #{row['activity_id']}  {sport_class}  {started}  {distance}")
        else:
            sport = _inventory_text(row["sport"] or "unknown")
            provider = _inventory_text(row["provider"])
            linked = row["activity_id"]
            link = "unlinked" if linked is None else f"linked to activity #{linked}"
            print(
                f"  source #{row['source_record_id']}  {provider}  "
                f"{sport}  {started}  {distance}  {link}"
            )


def _print_fit_review(review):
    def text(value):
        return "unavailable" if value is None else _inventory_text(str(value))

    def intervals(summary, indent=""):
        if summary is None:
            print(f"{indent}Observed intervals: unavailable")
            return
        eligible = text(summary.get("observed_eligible_seconds"))
        print(f"{indent}Observed eligible seconds: {eligible}")
        paused = text(summary.get("paused_seconds_within_short_intervals"))
        unknown = text(summary.get("excluded_unknown_timer_seconds"))
        print(f"{indent}Paused seconds within short intervals: {paused}")
        print(f"{indent}Excluded unknown timer seconds: {unknown}")
        for field, label, unit in (
            ("heart_rate", "Heart rate", "bpm"),
            ("speed", "Speed", "m/s"),
            ("cadence", "Cadence", "rpm"),
            ("power", "Power", "W"),
        ):
            values = summary.get("fields", {}).get(field, {})
            print(
                f"{indent}{label}: valid {text(values.get('valid_seconds'))} s; "
                f"weighted mean {text(values.get('weighted_mean'))} {unit}"
            )

    metrics = review.metrics
    print("FIT review")
    compat = review.provenance.get('compatibility')
    if compat is not None:
        print(f"Parser: {text(review.provenance['parser'])}")
        print(f"Validated compatibility; affected messages: {compat['affected_message_count']}")
        print("Malformed Event data and derived fields were excluded; native fields only.")
    print(f"Records: {text(metrics.get('record_count'))}; laps: {text(metrics.get('lap_count'))}")
    intervals(metrics.get("observed_intervals"))
    print("Power: FIT record power; measurement method unknown.")
    print(f"Timer provenance: {text(review.provenance.get('timer_state'))}")
    print(
        "Intervals use adjacent original records and the left sample; gaps, clock issues, "
        "and unknown timer state can exclude time. No timer events means active is assumed."
    )
    print(f"Maximum eligible interval: {text(review.provenance.get('max_interval_seconds'))} s")
    limitations = ", ".join(text(item) for item in review.limitations) or "none reported"
    print(f"Limitations: {limitations}")
    for lap in metrics.get("lap_summaries", []):
        print(f"Lap {text(lap.get('ordinal'))}:")
        start, end = text(lap.get("start_time")), text(lap.get("end_time"))
        print(f"  Boundaries: start {start}; end {end}; end source {text(lap.get('end_source'))}")
        reason = lap.get("unavailable_reason")
        print(f"  Summary availability: {text(reason) if reason else 'available'}")
        source = lap.get("source_metrics", {})
        for key, label, unit in (
            ("total_distance", "Distance", "m"),
            ("total_elapsed_time", "Elapsed time", "s"),
            ("total_timer_time", "Timer time", "s"),
        ):
            value = source.get(key, {}).get("value")
            if value is not None:
                print(f"  {label}: {text(value)} {unit}")
        intervals(lap.get("observed_intervals"), "  ")


def _coros_pair_command(commands, args):
    # Selection and execution share one lock so another process cannot replace
    # the selected pair between these operations.
    with commands._writer_lock():
        prior = commands.writer_locked
        commands.writer_locked = True
        try:
            commands.select(args.label_id, args.sport_type)
            if args.command == "coros-detail":
                return commands.detail()
            if args.command == "coros-laps":
                return commands.laps()
            from .coros_fit import fetch_selected_fit

            return fetch_selected_fit(
                commands, allowed_hosts=args.approved_host, direct=not args.url_delivery
            )
        finally:
            commands.writer_locked = prior


def _confirm_keep(prompt: str) -> bool:
    while True:
        answer = input(prompt).strip().lower()
        if answer in {"", "y", "yes"}:
            return True
        if answer in {"n", "no"}:
            return False
        print("Please answer yes or no.")


def _require_private_review_dir(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ConfigurationError("review storage directory is not private")


def _review_verified_fit(raw_dir: Path, sha256: str):
    for suffix in (".fit", ".fit.gz"):
        source = raw_dir / f"{sha256}{suffix}"
        try:
            info = source.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode):
            raise FitImportError("not a regular file")
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as original:
            info = os.fstat(original.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_FIT_BYTES:
                raise FitImportError("not a regular FIT file within the byte limit")
            # Decode the bytes we hashed, not the original path reopened after verification.
            with tempfile.TemporaryDirectory(dir=raw_dir, prefix=".review-") as work_dir:
                snapshot = Path(work_dir) / f"original{suffix}"
                digest = hashlib.sha256()
                remaining = MAX_FIT_BYTES
                with snapshot.open("wb") as copy:
                    while chunk := original.read(min(1024 * 1024, remaining + 1)):
                        remaining -= len(chunk)
                        if remaining < 0:
                            raise FitImportError("FIT exceeds byte limit")
                        digest.update(chunk)
                        copy.write(chunk)
                if digest.hexdigest() != sha256:
                    raise FitImportError("FIT SHA-256 mismatch")
                return review_fit(snapshot, sha256)
    raise FileNotFoundError


def _review_fit_command(args) -> int:
    if not re.fullmatch(r"[0-9a-fA-F]{64}", args.sha256):
        print(
            "FIT review failed: SHA-256 must be exactly 64 hexadecimal characters",
            file=sys.stderr,
        )
        return 2
    try:
        settings = Settings.from_environment()
        data_dir = (args.data_dir or settings.data_dir).expanduser()
    except (ConfigurationError, OSError, ValueError, RuntimeError, TypeError, AttributeError):
        print("FIT review failed: invalid or unavailable settings", file=sys.stderr)
        return 1

    try:
        # Review requires existing storage, not database or directory initialization.
        _require_private_review_dir(data_dir)
        lock_path = data_dir / ".writer.lock"
        try:
            lock_info = lock_path.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISREG(lock_info.st_mode) or lock_info.st_uid != os.getuid():
                raise ConfigurationError("invalid writer lock")
        with exclusive_lock(lock_path):
            raw_dir = data_dir / "raw"
            _require_private_review_dir(raw_dir)
            review = _review_verified_fit(raw_dir, args.sha256.lower())
    except ProcessLocked:
        print("FIT review failed: storage busy", file=sys.stderr)
        return 1
    except ConfigurationError:
        print("FIT review failed: storage is not private or the lock is invalid", file=sys.stderr)
        return 1
    except (FitImportError, OSError, ValueError):
        print(
            "FIT review failed: original FIT unavailable, invalid, or SHA-256 mismatch",
            file=sys.stderr,
        )
        return 1

    if args.text:
        _print_fit_review(review)
    else:
        print(
            json.dumps(
                {
                    "kind": review.kind,
                    "metrics": review.metrics,
                    "coverage": review.coverage,
                    "limitations": review.limitations,
                    "provenance": review.provenance,
                },
                sort_keys=True,
                default=str,
            )
        )
    return 0


def main(argv: list[str] | None = None) -> int:
    command_parser = parser()
    args, extras = command_parser.parse_known_args(argv)
    if args.command in {'backup-local', 'restore-local'}:
        from .recovery import run

        if extras:
            command_parser.error('invalid local recovery arguments (see --help)')
        return run(args)
    if args.command == 'review-week':
        from .weekly_cli import run

        if extras:
            command_parser.error('invalid local review arguments (see --help)')
        return run(args)
    if args.command in {"matches", "evidence", "review-activity"}:
        if extras:
            command_parser.error("invalid local review arguments (see --help)")
        return run_match_command(args)
    if args.command == 'coros-maintenance':
        from .coros_maintenance_cli import run

        return run(args, extras)
    if extras:
        command_parser.error(f"unrecognized arguments: {' '.join(extras)}")
    if args.command == "check-private-artifacts":
        return check_private_artifacts()
    if args.command == "review-fit":
        return _review_fit_command(args)
    if args.command == "status" and args.provider and not args.verify:
        command_parser.error("status --provider requires --verify")
    maintenance = args.command in {"strava-reset", "strava-refresh", "strava-reconcile"}
    try:
        local = Settings.from_environment(load_provider_credentials=False)
        directory = args.data_dir.expanduser() if args.data_dir else local.data_dir
        if (directory / 'offline-config.toml').is_file():
            if args.command not in {'sync-status', 'totals'}:
                print('Offline restore: this command is disabled.', file=sys.stderr)
                return 1
            settings = local
        else:
            settings = (local if args.command in {'strava-reset', 'sync-status'}
                        else Settings.from_environment())
        if args.data_dir:
            settings = type(settings)(
                args.data_dir.expanduser(),
                settings.timezone,
                settings.strava_client_id,
                settings.strava_client_secret,
                settings.coros_allowed_hosts,
            )
        if args.command == "status":
            from .provider_status import provider_status

            providers = provider_status(settings, verify=args.verify, provider=args.provider)
            print(json.dumps({
                "data_dir": str(settings.data_dir),
                "timezone": settings.timezone.key,
                "providers": providers,
            }, sort_keys=True))
            return int(any(
                entry.get("live_connection", {}).get("status") == "failure"
                for entry in providers.values()
            ))
        settings.initialize()
        store = Store(settings.database_path)
        store.migrate()
    except (SQLiteError, OSError, ValueError, TypeError, AttributeError, RuntimeError):
        if args.command == "status":
            print("Status failed: local configuration unavailable", file=sys.stderr)
            return 1
        if not maintenance:
            raise
        print("Strava maintenance failed: local configuration or storage unavailable",
              file=sys.stderr)
        return 1
    if args.command in _INVENTORIES:
        _print_inventory(args, store, settings.timezone)
        return 0
    if args.command == "init":
        print(
            json.dumps(
                {
                    "data_dir": str(settings.data_dir),
                    "database": str(settings.database_path),
                    "timezone": settings.timezone.key,
                },
                sort_keys=True,
            )
        )
        return 0
    if args.command == "strava-authorize":
        if args.configure or not settings.strava_client_id or not settings.strava_client_secret:
            if not args.configure:
                print(
                    "Strava authorization requires a client ID and client secret. "
                    "Use --configure to enter them locally.",
                    file=sys.stderr,
                )
                return 2
            client_id = settings.strava_client_id
            client_secret = settings.strava_client_secret
            if client_id:
                print(f"Strava client ID: {client_id}")
            if not client_id or not _confirm_keep("Keep this client ID? [Y/n] "):
                client_id = input("Strava application client ID: ").strip()
            if client_secret:
                print("A client secret is saved.")
            if not client_secret or not _confirm_keep("Keep the saved secret? [Y/n] "):
                client_secret = getpass.getpass(
                    "Strava application client secret (hidden): "
                ).strip()
            try:
                config_path = os.environ.get("COACHING_CONFIG_PATH")
                secrets_path = os.environ.get("COACHING_SECRETS_PATH")
                configure_strava_credentials(
                    client_id,
                    client_secret,
                    config_path=Path(config_path).expanduser() if config_path else None,
                    secrets_path=Path(secrets_path).expanduser() if secrets_path else None,
                )
                loaded_settings = Settings.from_environment()
                settings = type(settings)(
                    settings.data_dir,
                    loaded_settings.timezone,
                    client_id,
                    client_secret,
                    loaded_settings.coros_allowed_hosts,
                )
            except ConfigurationError as exc:
                print(f"Strava setup failed: {exc}", file=sys.stderr)
                return 2
        try:
            opener = (lambda url: False) if args.print_url else webbrowser.open
            with exclusive_lock(settings.data_dir / ".writer.lock"):
                result = authorize_strava(
                    client_id=settings.strava_client_id,
                    client_secret=settings.strava_client_secret,
                    tokens=TokenStore(settings.token_path),
                    open_browser=opener,
                )
        except (AuthorizationError, ProcessLocked) as exc:
            print(f"Strava authorization failed: {exc}", file=sys.stderr)
            return 1
        print(json.dumps({"provider": result.provider, "granted_scopes": result.granted_scopes}))
        return 0
    if args.command in {
        "strava-activities", "strava-activity", "strava-streams", "strava-sync", "strava-drain",
        "strava-refresh", "strava-reset", "strava-reconcile",
    }:
        from contextlib import nullcontext
        from datetime import UTC, datetime, timedelta

        from .strava import RequestBudget, StravaClient, StravaError
        from .strava_commands import (
            StravaCommandError,
            get_strava_activity,
            get_strava_streams,
            list_strava_activities,
            refresh_strava_components,
            reset_strava_components,
            sync_strava,
        )

        if args.command == "strava-reset":
            try:
                output = reset_strava_components(
                    store, source_ids=args.source_id, components=args.component,
                    lock=lambda: exclusive_lock(settings.data_dir / ".writer.lock"),
                )
            except StravaCommandError as exc:
                print(f"Strava reset failed: {exc}", file=sys.stderr)
                return 1
            except (SQLiteError, OSError, ProcessLocked):
                print("Strava reset failed: local storage or writer lock unavailable",
                      file=sys.stderr)
                return 1
            print(json.dumps(output, sort_keys=True))
            return 0
        if not settings.strava_client_id or not settings.strava_client_secret:
            print("Strava credentials missing; run strava-authorize --configure", file=sys.stderr)
            return 2
        try:
            client = StravaClient(
                settings.strava_client_id,
                settings.strava_client_secret,
                TokenStore(settings.token_path),
            )
            managed = (
                nullcontext() if args.command in {
                    "strava-sync", "strava-drain", "strava-refresh", "strava-reconcile",
                } else client.managed(store, RequestBudget())
            )
            with exclusive_lock(settings.data_dir / ".writer.lock"), managed:
                if args.command == "strava-drain":
                    output = sync_strava(
                        client, store, lock=nullcontext, drain_only=True,
                        max_requests=args.max_requests,
                    )
                elif args.command == "strava-refresh":
                    output = refresh_strava_components(
                        client, store, source_ids=args.source_id, components=args.component,
                        lock=nullcontext, max_requests=args.max_requests,
                    )
                elif args.command in {"strava-activities", "strava-sync", "strava-reconcile"}:
                    start = (
                        datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=UTC)
                        if args.start is not None
                        else None
                    )
                    end = (
                        datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=UTC)
                        + timedelta(days=1)
                        if args.end is not None
                        else None
                    )
                    kwargs = dict(
                        after=start, before=end, per_page=args.limit, max_pages=args.pages
                    )
                    if args.command != "strava-activities":
                        output = sync_strava(
                            client, store, lock=nullcontext, max_requests=args.max_requests,
                            reconcile=args.command == "strava-reconcile", **kwargs,
                        )
                    else:
                        output = list_strava_activities(
                            client, lock=nullcontext, total_limit=args.limit, **kwargs
                        )
                elif args.command == "strava-activity":
                    output = get_strava_activity(client, args.activity_id, lock=nullcontext)
                else:
                    output = get_strava_streams(
                        client, args.activity_id, tuple(args.keys.split(",")), lock=nullcontext
                    )
        except (SQLiteError, OSError, ProcessLocked):
            print("Strava query failed: local storage or writer lock unavailable", file=sys.stderr)
            return 1
        except (StravaCommandError, StravaError, ValueError, OverflowError) as exc:
            private_command = args.command in {"strava-refresh", "strava-reconcile"}
            message = (
                "invalid request or response"
                if private_command and not isinstance(exc, StravaCommandError) else str(exc)
            )
            print(f"Strava query failed: {message}", file=sys.stderr)
            return 1
        print(json.dumps(output, sort_keys=True))
        return 0
    if args.command in {
        "coros-activities",
        "coros-select",
        "coros-detail",
        "coros-laps",
        "coros-fetch-fit",
        "coros-sync",
        "coros-drain",
    }:
        from datetime import date

        from .coros_commands import CorosCommandError, CorosCommands
        from .coros_connection import CorosConnectionError, invoke_coros_operation
        from .coros_queue import sync_coros
        from .coros_transport import CorosBudgetStop

        managed = args.command in {'coros-sync', 'coros-drain'}

        commands = CorosCommands.connected(
            settings.data_dir, store, invoke=invoke_coros_operation,
            timeout_seconds=30 if managed else 180,
        )
        try:
            if getattr(args, "explicit_coros_pair", False):
                output = _coros_pair_command(commands, args)
            elif managed:
                bounds = {} if args.command == 'coros-drain' else dict(
                    start=date.fromisoformat(args.start), end=date.fromisoformat(args.end),
                    limit=args.limit, sport_type_codes=args.sport,
                )
                output = sync_coros(commands, max_attempts=args.max_attempts, **bounds)
            elif args.command == "coros-activities":
                output = commands.history(
                    date.fromisoformat(args.start),
                    date.fromisoformat(args.end),
                    limit=args.limit,
                    sport_type_codes=args.sport,
                )
            elif args.command == "coros-select":
                commands.select(args.label_id, args.sport_type)
                output = {"selected": True}
            elif args.command == "coros-detail":
                output = commands.detail()
            elif args.command == "coros-fetch-fit":
                from .coros_fit import fetch_selected_fit

                output = fetch_selected_fit(
                    commands, allowed_hosts=args.approved_host, direct=not args.url_delivery
                )
            else:
                output = commands.laps()
        except CorosBudgetStop as exc:
            output = {'provider': 'coros', 'stop': 'budget', 'budget_reason': exc.reason}
        except (CorosCommandError, CorosConnectionError, ProcessLocked, ValueError) as exc:
            message = 'COROS acquisition failed' if managed else f'COROS query failed: {exc}'
            print(message, file=sys.stderr)
            return 1
        print(json.dumps(output, sort_keys=True))
        return int(managed and output.get('provider_failure', False))
    if args.command in {"coros-authorize", "coros-tools"}:
        from time import time

        from .coros_connection import CorosConnectionError, discover_coros
        from .coros_transport import CorosBudgetStop, CorosTransportBudget, call_with_cooldown
        from .oauth import OAuthError

        try:
            with exclusive_lock(settings.data_dir / ".writer.lock"):
                interactive = args.command == 'coros-authorize'
                budget = CorosTransportBudget(seconds=300 if interactive else 180)
                inventory = call_with_cooldown(store, time, lambda: discover_coros(
                    settings.data_dir,
                    interactive=args.command == "coros-authorize",
                    endpoint=args.endpoint,
                    print_url=getattr(args, "print_url", False),
                    budget=budget,
                ), budget=budget)
        except CorosBudgetStop as exc:
            inventory = {'provider': 'coros', 'stop': 'budget', 'budget_reason': exc.reason}
        except (CorosConnectionError, OAuthError, ProcessLocked) as exc:
            print(f"COROS connection failed: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(inventory, sort_keys=True))
        return 0
    if args.command == "coros-connect":
        print(
            json.dumps(
                {
                    "provider": "coros",
                    "mcp_endpoint": "https://mcp.coros.com/mcp",
                    "status": "not_connected_by_this_command",
                    "detail": (
                        "Use coros-authorize for explicit OAuth and schema discovery; "
                        "coros-tools never opens a consent browser. "
                        "This guidance command does not contact COROS."
                    ),
                },
                sort_keys=True,
            )
        )
        return 0
    if args.command == "import-fit":
        with exclusive_lock(settings.data_dir / ".writer.lock"):
            digest, stored, fit_parser = import_fit(
                args.path, settings.data_dir / 'raw', with_parser=True,
            )
            inserted = store.store_original_file(
                digest,
                str(stored.relative_to(settings.data_dir)),
                "local_fit",
                stored.stat().st_size,
                fit_parser,
            )
        print(json.dumps({"sha256": digest, "path": str(stored), "new": inserted,
                          "parser": fit_parser}, sort_keys=True))
        return 0
    if args.command == "totals":
        print(json.dumps(store.sport_totals(), sort_keys=True))
        return 0
    scheduler = Scheduler(store, settings.data_dir / ".writer.lock")
    if args.command in {"sync-enable", "sync-disable"}:
        scheduler.set_enabled(args.provider, args.command == "sync-enable")
        print(json.dumps({"provider": args.provider, "enabled": args.command == "sync-enable"}))
        return 0
    if args.command == "sync-status":
        print(json.dumps(scheduler.status(), sort_keys=True))
        return 0
    if args.command == "sync-run-due":
        from .provider_jobs import provider_jobs

        outcome = scheduler.run_due(provider_jobs(settings, store), include_reports=True)
        print(json.dumps(outcome, sort_keys=True))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
