"""Local-only review commands, with no provider credential loading."""

import argparse
import json
import sys
from sqlite3 import Error as SQLiteError

from .activity_review import review_activity
from .config import Settings
from .evidence_service import build_evidence, reprocess_strava
from .fit_decode import COMPAT_LIMITATION, compat_parser, strict_parser
from .match_decisions import review, valid_token
from .match_output import current_listing, listing, show
from .match_queue_cli import run_queue
from .match_service import MAX_CANDIDATES, MatchError, _id, assess
from .match_work import DEFAULT_SOURCES, drain_matching, work_status
from .review_text import activity_text, confirmation_text, match_list_text, match_text
from .storage import Store

_PUBLIC_EVIDENCE_LIMITATIONS = frozenset({
    COMPAT_LIMITATION, 'fit_compatibility_native_fields_only',
    'fit_timer_duration_conflict', 'strava_moving_time_conflict', 'no_observed_active_time',
    'missing_utc_identity_anchors', 'unknown_sport', 'unknown_subtype',
    'insufficient_detailed_evidence', 'distance_reset', 'conflicting_strava_sport',
    'invalid_time_offsets', 'multiple_fit_sessions', 'missing_fit_session',
    'invalid_fit_session_bounds', 'invalid_fit_record_clock', 'fit_records_outside_session',
    'missing_or_invalid_fit_distance_samples', 'missing_or_invalid_fit_hr_samples',
    'ambiguous_fit_timer_event', 'unplaced_fit_timer_event', 'fit_timer_unobserved',
    'fit_timer_events_outside_session',
}) | frozenset(
    pattern.format(key=key)
    for key in ('time', 'distance', 'heartrate', 'moving')
    for pattern in ('missing_{key}_stream', 'invalid_{key}_stream_metadata',
                    '{key}_alignment_unverified', 'unaligned_{key}_stream',
                    'invalid_{key}_samples')
)


class _LocalParser(argparse.ArgumentParser):
    def error(self, message):
        argparse.ArgumentParser.error(self, "invalid local review arguments (see --help)")


def _local_id(value):
    if not value.isascii() or not value.isdecimal() or len(value) > 19 or not _id(int(value)):
        raise argparse.ArgumentTypeError("expected a positive local ID")
    return int(value)


def _token(value):
    if not valid_token(value):
        raise argparse.ArgumentTypeError("expected a local preview token")
    return value


def add_arguments(sub):
    activity = sub.add_parser("review-activity", help="review a local canonical activity")
    activity.error = _LocalParser.error.__get__(activity)
    activity.add_argument("id", type=_local_id, metavar="ACTIVITY_ID")

    matches = sub.add_parser("matches", help="assess or review local match suggestions")
    matches.error = _LocalParser.error.__get__(matches)
    actions = matches.add_subparsers(dest="match_action", required=True, parser_class=_LocalParser)
    listing_parser = actions.add_parser('list', help='list current pair assessments')
    listing_parser.add_argument('--history', action='store_true', help='list immutable history')
    listing_parser.add_argument('--include-resolved', action='store_true',
                                help='include linked pairs; history unchanged')
    for name in ('drain', 'reconcile'):
        local = actions.add_parser(name, help='process retained evidence without provider access')
        local.add_argument('--limit', type=_local_id, default=DEFAULT_SOURCES)
    automatic = actions.add_parser('auto-link', help='inspect or opt into automatic linking')
    mode = automatic.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true',
                      help='inspect a read-only snapshot; does not enable linking')
    mode.add_argument('--enable', action='store_true',
                      help='authorize linking now offline and on future qualifying syncs, '
                           'including an already configured scheduled caller')
    mode.add_argument('--disable', action='store_true', help='stop future automatic links')
    automatic.add_argument('--json', action='store_true', help='show machine-readable output')
    undo = actions.add_parser('auto-undo', help='preview or undo an automatic decision')
    undo.add_argument('id', type=_local_id, metavar='DECISION_ID')
    undo.add_argument('--apply', type=_token, metavar='PREVIEW_TOKEN')
    undo.add_argument('--json', action='store_true', help='show machine-readable output')
    work = actions.add_parser('work', help='show local matching processing status')
    work.add_argument('--limit', type=_local_id, default=DEFAULT_SOURCES)
    work.add_argument('--after', type=_local_id, default=0)
    listing_parser.add_argument("--limit", type=_local_id, default=20)
    listing_parser.add_argument("--before", type=_local_id, metavar="ASSESSMENT_ID")
    listing_parser.add_argument("--source", type=_local_id, metavar="SOURCE_ID")
    show_parser = actions.add_parser("show", help="show one historical assessment")
    show_parser.add_argument("id", type=_local_id, metavar="ASSESSMENT_ID")
    assess_parser = actions.add_parser("assess", help="explicitly assess one local source")
    assess_parser.add_argument("source", type=_local_id, metavar="SOURCE_ID")
    assess_parser.add_argument("--limit", type=_local_id, default=MAX_CANDIDATES)

    for action, target, option in (
        ("confirm", "ASSESSMENT_ID", "--primary"), ("reject", "ASSESSMENT_ID", None),
        ("unlink", "SOURCE_ID", "--replacement"), ("primary", "ACTIVITY_ID", "--source"),
    ):
        help_text = ('review matches interactively, or confirm one assessment by ID'
                     if action == 'confirm' else f'preview or explicitly apply {action}')
        parser = actions.add_parser(action, help=help_text, description=help_text)
        if action == 'confirm':
            parser.add_argument('id', type=_local_id, metavar=target, nargs='?',
                                help='omit to review the chronological queue in a terminal')
        else:
            parser.add_argument('id', type=_local_id, metavar=target)
        apply_mode = parser.add_mutually_exclusive_group() if action == 'confirm' else parser
        apply_mode.add_argument("--apply", type=_token, metavar="PREVIEW_TOKEN",
                                help="apply a previously reviewed token without prompting")
        if action == 'confirm':
            apply_mode.add_argument('--preview', action='store_true',
                                    help='show the proposal without prompting or applying')
        if option:
            parser.add_argument(option, dest="option", type=_local_id, metavar="SOURCE_ID",
                                required=action == "primary")
        else:
            parser.set_defaults(option=None)

        if action == 'confirm':
            confirm_parser = parser

    for parser in (activity, listing_parser, show_parser, confirm_parser):
        output_format = parser.add_mutually_exclusive_group()
        output_format.add_argument('--json', action='store_true',
                                   help='show JSON instead of tables')
        output_format.add_argument('--text', action='store_true',
                                   help='show readable tables (default; compatibility alias)')

    evidence = sub.add_parser("evidence", help="normalize selected retained local inputs")
    evidence.error = _LocalParser.error.__get__(evidence)
    actions = evidence.add_subparsers(dest="evidence_action", required=True,
                                     parser_class=_LocalParser)
    build = actions.add_parser("buildlocal", help="normalize one exact local input without fetch")
    build.add_argument("source", type=_local_id, metavar="SOURCE_ID")
    choice = build.add_mutually_exclusive_group(required=True)
    choice.add_argument("--strava-snapshot", type=_local_id, metavar="SNAPSHOT_ID")
    choice.add_argument("--coros-fit-acquisition", type=_local_id, metavar="ACQUISITION_ID")
    replay = actions.add_parser("reprocess-strava", help="derive snapshots from retained responses")
    replay.add_argument("sources", nargs="+", type=_local_id, metavar="SOURCE_ID",
                        help="1–20 distinct local Strava source IDs")


def run(args):
    try:
        queue = args.command == 'matches' and args.match_action == 'confirm' and args.id is None
        if queue:
            if args.apply is not None or args.option is not None or args.preview:
                raise MatchError('--apply, --primary, and --preview require an assessment ID')
            if args.json or not (sys.stdin.isatty() and sys.stdout.isatty()):
                raise MatchError('The review queue requires terminal input and output and does not '
                                 'support --json; supply an assessment ID for a preview')
        settings = Settings.from_environment(load_provider_credentials=False)
        store = Store(args.data_dir.expanduser() / settings.database_path.name
                      if args.data_dir else settings.database_path)
        if queue:
            return run_queue(store, timezone=settings.timezone)
        table_command = (args.command == 'review-activity' or
                         (args.command == 'matches' and
                          args.match_action in ('list', 'show', 'confirm')))
        text = table_command and not args.json
        if args.command == "review-activity":
            output = review_activity(store, args.id)
        elif args.command == "evidence" and args.evidence_action == "reprocess-strava":
            output = reprocess_strava(store, args.sources, migrate=True)
        elif args.command == "evidence":
            result = build_evidence(store, args.source, strava_snapshot_id=args.strava_snapshot,
                                    coros_fit_acquisition_id=args.coros_fit_acquisition,
                                    migrate=True)
            public_parsers = {strict_parser(), compat_parser(), 'strava-keyed-json-v1'}
            output = dict(
                id=result.id, source_id=result.source_id, rules_version=result.rules_version,
                parser_version=(result.parser_version if result.parser_version in public_parsers
                                else 'unknown'),
                limitations=[code for code in result.limitations
                             if code in _PUBLIC_EVIDENCE_LIMITATIONS],
            )
        elif args.match_action == "assess":
            output = assess(store, args.source, limit=args.limit, migrate=True)
        elif args.match_action in ('drain', 'reconcile'):
            output = drain_matching(store, limit=args.limit, migrate=True,
                                    reconcile=args.match_action == 'reconcile')
        elif args.match_action == 'auto-link':
            from .auto_link import inspect, set_enabled

            if args.enable or args.disable:
                output = set_enabled(store, args.enable)
            else:
                output = inspect(store, dry_run=args.dry_run)
            if not args.json:
                from .auto_link import text_report

                print(text_report(output))
                return 0
        elif args.match_action == 'auto-undo':
            from .match_decisions import undo_auto

            output = undo_auto(store, args.id, apply=args.apply)
        elif args.match_action == 'work':
            output = work_status(store, limit=args.limit, after=args.after)
        elif args.match_action == 'list':
            reader = listing if args.history else current_listing
            options = {} if args.history else {'include_resolved': args.include_resolved}
            output = reader(store, limit=args.limit, before=args.before, source=args.source,
                            text_details=text, **options)
        elif args.match_action == "show":
            output = show(store, args.id, text_details=text)
        else:
            output = review(store, args.match_action, args.id, option=args.option, apply=args.apply,
                            text_details=text)
        if not text:
            print(json.dumps(output, ensure_ascii=True, allow_nan=False,
                             sort_keys=args.command == "review-activity"))
        elif args.command == 'review-activity':
            print(activity_text(output))
        elif args.match_action == 'list':
            print(match_list_text(output, history=args.history, timezone=settings.timezone))
        elif args.match_action == 'show':
            print(match_text(output, timezone=settings.timezone))
        else:
            if (args.apply is None and not args.preview
                    and sys.stdin.isatty() and sys.stdout.isatty()):
                # review() has closed its database context before we wait for input.
                print(confirmation_text(output, show_token=False), flush=True)
                try:
                    answer = input('Apply this match confirmation? [y/N] ')
                except KeyboardInterrupt:
                    print('\nMatch confirmation cancelled; no changes made.')
                    return 130
                except EOFError:
                    print('\nMatch confirmation not applied; no changes made.')
                    return 0
                if answer.strip().lower() not in {'y', 'yes'}:
                    print('Match confirmation not applied; no changes made.')
                    return 0
                output = review(store, 'confirm', args.id, option=args.option,
                                apply=output['preview_token'])
            print(confirmation_text(output))
        return 0
    except MatchError as exc:
        # MatchError messages are fixed, local diagnostics without interpolated inputs.
        print(f"Local review failed: {exc}", file=sys.stderr)
        return 1
    except (SQLiteError, OSError, ValueError, TypeError, RuntimeError, OverflowError):
        print("Local review failed: invalid input, missing evidence, or unavailable storage",
              file=sys.stderr)
        return 1
