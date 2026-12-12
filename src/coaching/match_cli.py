"""Local-only review commands, with no provider credential loading."""

import argparse
import json
import sys
from sqlite3 import Error as SQLiteError

from .config import Settings
from .evidence_service import build_evidence
from .match_decisions import review, valid_token
from .match_output import listing, show
from .match_service import MAX_CANDIDATES, MatchError, _id, assess
from .storage import Store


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
    matches = sub.add_parser("matches", help="assess or review local match suggestions")
    matches.error = _LocalParser.error.__get__(matches)
    actions = matches.add_subparsers(dest="match_action", required=True, parser_class=_LocalParser)
    listing_parser = actions.add_parser("list", help="list immutable historical assessments")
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
        parser = actions.add_parser(action, help=f"preview or explicitly apply {action}")
        parser.add_argument("id", type=_local_id, metavar=target)
        parser.add_argument("--apply", type=_token, metavar="PREVIEW_TOKEN")
        if option:
            parser.add_argument(option, dest="option", type=_local_id, metavar="SOURCE_ID",
                                required=action == "primary")
        else:
            parser.set_defaults(option=None)

    evidence = sub.add_parser("evidence", help="normalize selected retained local inputs")
    evidence.error = _LocalParser.error.__get__(evidence)
    actions = evidence.add_subparsers(dest="evidence_action", required=True,
                                     parser_class=_LocalParser)
    build = actions.add_parser("buildlocal", help="normalize one exact local input without fetch")
    build.add_argument("source", type=_local_id, metavar="SOURCE_ID")
    choice = build.add_mutually_exclusive_group(required=True)
    choice.add_argument("--strava-snapshot", type=_local_id, metavar="SNAPSHOT_ID")
    choice.add_argument("--coros-fit-acquisition", type=_local_id, metavar="ACQUISITION_ID")


def run(args):
    try:
        settings = Settings.from_environment(load_provider_credentials=False)
        store = Store(args.data_dir.expanduser() / settings.database_path.name
                      if args.data_dir else settings.database_path)
        if args.command == "evidence":
            store.migrate()
            result = build_evidence(store, args.source, strava_snapshot_id=args.strava_snapshot,
                                    coros_fit_acquisition_id=args.coros_fit_acquisition)
            output = dict(id=result.id, source_id=result.source_id,
                          rules_version=result.rules_version)
        elif args.match_action == "assess":
            store.migrate()
            output = assess(store, args.source, limit=args.limit)
        elif args.match_action == "list":
            output = listing(store, limit=args.limit, before=args.before, source=args.source)
        elif args.match_action == "show":
            output = show(store, args.id)
        else:
            output = review(store, args.match_action, args.id, option=args.option, apply=args.apply)
        print(json.dumps(output, ensure_ascii=True, allow_nan=False))
        return 0
    except MatchError as exc:
        # MatchError messages are fixed, local diagnostics without interpolated inputs.
        print(f"Local review failed: {exc}", file=sys.stderr)
        return 1
    except (SQLiteError, OSError, ValueError, TypeError, RuntimeError, OverflowError):
        print("Local review failed: invalid input, missing evidence, or unavailable storage",
              file=sys.stderr)
        return 1
