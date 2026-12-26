"""Operator commands with bounded arguments and privacy-safe output."""

import argparse
import json
import sys
from dataclasses import asdict
from datetime import date
from sqlite3 import Error as SQLiteError

from .config import Settings
from .coros_commands import CorosCommandError, CorosCommands, _history_arguments
from .coros_connection import CorosConnectionError, invoke_coros_operation
from .coros_fit_reprocess import FitReprocessError, reprocess_fit, validate_reprocess_selection
from .coros_maintenance import (
    reconcile_history,
    refresh_fit,
    refresh_status,
    reset_jobs,
    validate_selection,
)
from .coros_transport import CorosBudgetStop
from .fit_orphans import InventoryChanged, InventoryJournal, _cursor, inventory_fit_orphans
from .legacy_fit import LegacyFitStorageError, verify_legacy_coros_fit_associations
from .live_fit import _namespace, recover_fit_intents
from .locks import ProcessLocked
from .storage import Store


def _invalid_arguments(self, _message):
    argparse.ArgumentParser.error(self, 'invalid COROS maintenance arguments (see --help)')


def _number(text):
    if not text.isascii() or not text.isdecimal() or len(text) > 19:
        raise argparse.ArgumentTypeError('expected a bounded local integer')
    return int(text)


def add_arguments(children):
    for action, help_text in (
        ('refresh', 'explicitly refresh selected completed FITs'),
        ('refresh-status', 'show latest refreshes for selected local sources'),
        ('reset', 'reset selected blocked or exhausted FIT jobs offline'),
        ('reconcile', 're-observe one history window without draining or resetting FIT jobs'),
        ('recover-fit', 'recover a page of retained FIT intents offline'),
        ('reprocess-fit', 'reprocess the latest retained embedded FIT response offline'),
        ('verify-legacy-fit', 'explicitly verify a page of legacy FIT associations offline'),
        ('fit-orphans', 'inspect a page of unregistered FIT-shaped entries without writes'),
    ):
        child = children.add_parser(action, help=help_text)
        child.error = _invalid_arguments.__get__(child)
        child.set_defaults(command='coros-maintenance', maintenance_action=action)
        if action in {'reset', 'refresh', 'refresh-status'}:
            child.add_argument('source_ids', type=_number, metavar='SOURCE_ID', nargs='+')
        elif action == 'reprocess-fit':
            child.add_argument('source_id', type=_number, metavar='LOCAL_SOURCE_ID')
            child.add_argument('--response', metavar='LOCAL_RESPONSE_REF',
                               help='require this retained response SHA-256 reference')
        elif action == 'reconcile':
            child.add_argument('--start', required=True, help='inclusive date YYYY-MM-DD')
            child.add_argument('--end', required=True, help='inclusive date YYYY-MM-DD')
            child.add_argument('--limit', type=_number, default=20)
            child.add_argument('--sport', type=int, action='append')
        else:
            child.add_argument('--limit', type=_number, default=5)
            if action == 'fit-orphans':
                child.add_argument('--cursor', metavar='LOCAL_CURSOR')
            else:
                child.add_argument('--cursor', type=_number, default=0)


def _arguments(args, action):
    if action in {'reset', 'refresh', 'refresh-status'}:
        return validate_selection(args.source_ids)
    if action == 'reprocess-fit':
        validate_reprocess_selection(args.source_id, args.response)
        return dict(source_id=args.source_id, response=args.response)
    if action == 'reconcile':
        bounds = dict(start=date.fromisoformat(args.start), end=date.fromisoformat(args.end),
                      limit=args.limit, sport_type_codes=args.sport)
        _history_arguments(**bounds)
        return bounds
    if not 1 <= args.limit <= 20:
        raise ValueError
    if action == 'fit-orphans':
        _cursor(args.cursor)
    elif not 0 <= args.cursor < 1 << 63:
        raise ValueError
    return dict(limit=args.limit, cursor=args.cursor)


def run(args, extras):
    action = args.maintenance_action
    try:
        if extras:
            raise ValueError
        selection = _arguments(args, action)
    except (ValueError, CorosCommandError):
        print('invalid_arguments', file=sys.stderr)
        return 2
    try:
        settings = Settings.from_environment(load_provider_credentials=False)
        directory = (args.data_dir or settings.data_dir).expanduser()
        if ((directory / 'offline-config.toml').is_file()
                and action not in {'fit-orphans', 'refresh-status'}):
            print('Offline restore: this command is disabled.', file=sys.stderr)
            return 1
        store = Store(directory / settings.database_path.name)
    except (OSError, ValueError, TypeError, AttributeError, RuntimeError):
        print('configuration_unavailable', file=sys.stderr)
        return 1
    try:
        if action == 'recover-fit':
            output = asdict(recover_fit_intents(store, migrate=True, **selection))
        elif action == 'reprocess-fit':
            output = asdict(reprocess_fit(store, migrate=True, **selection))
        elif action == 'verify-legacy-fit':
            output = asdict(verify_legacy_coros_fit_associations(store, migrate=True, **selection))
        elif action == 'fit-orphans':
            output = inventory_fit_orphans(store, **selection)
        else:
            with _namespace(store, store.path.parent, lock=True) as namespace:
                if action != 'refresh-status':
                    store.migrate()
                    namespace.check()
                if action == 'reset':
                    output = reset_jobs(namespace, selection)
                elif action == 'refresh-status':
                    output = {'refreshes': refresh_status(namespace, selection)}
                else:
                    commands = CorosCommands.connected(
                        store.path.parent, store, invoke=invoke_coros_operation, writer_locked=True,
                    )
                    output = (refresh_fit(commands, selection) if action == 'refresh'
                              else reconcile_history(commands, **selection))
    except InventoryChanged:
        print('inventory_restart_required', file=sys.stderr)
        return 1
    except InventoryJournal:
        print('inventory_requires_checkpointed_storage', file=sys.stderr)
        return 1
    except ProcessLocked:
        print('writer_lock_unavailable', file=sys.stderr)
        return 1
    except CorosBudgetStop as exc:
        output = {'stop': 'budget', 'budget_reason': exc.reason}
    except FitReprocessError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except CorosConnectionError:
        print('provider_unavailable', file=sys.stderr)
        return 1
    except CorosCommandError:
        print('provider_or_delivery_unavailable', file=sys.stderr)
        return 1
    except (SQLiteError, OSError, LegacyFitStorageError, ValueError) as exc:
        code = 'ineligible_selection' if type(exc) is ValueError and exc.args == (
            'ineligible_selection',
        ) else 'storage_unavailable'
        print(code, file=sys.stderr)
        return 1
    print(json.dumps(output, sort_keys=True))
    return 0
