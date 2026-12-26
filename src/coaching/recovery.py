"""Private SQLite/raw archives and isolated offline working restores."""

import json
import os
import shutil
import sqlite3
import stat
from contextlib import ExitStack, closing, contextmanager
from hashlib import file_digest, sha256
from pathlib import Path

from .legacy_fit import (
    _DIR_FLAGS,
    _open_data_directory,
    _private_db,
    _private_directory,
    _Unresolved,
)
from .live_fit import _namespace
from .storage import Store

DATABASE = 'coaching.sqlite3'
MANIFEST = 'manifest.json'
CHUNK = 1024 * 1024


class RecoveryError(ValueError):
    """Fixed, safe diagnostic for local recovery failures."""


def _safe_path(name, roots):
    if (not isinstance(name, str) or any(ord(c) < 32 or c in '\\' for c in name)
            or any(part in ('', '.', '..') for part in name.split('/'))
            or name.split('/')[0] not in roots):
        raise RecoveryError('Unsafe archive path')
    return name


@contextmanager
def _new_directory(path):
    with ExitStack() as stack:
        parent = _open_data_directory(path.parent, stack)
        os.mkdir(path.name, mode=0o700, dir_fd=parent)
        try:
            yield path
            os.fsync(parent)
        except BaseException:
            shutil.rmtree(path.name, dir_fd=parent)
            os.fsync(parent)
            raise


def _sync_directory(path):
    with closing_fd(os.open(path, _DIR_FLAGS)) as fd:
        os.fsync(fd)


def _open_file(fd, name, *, allow_internal_aliases=False):
    handle = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    info = os.fstat(handle)
    if not _private_db(info) or (info.st_nlink != 1 and not allow_internal_aliases):
        os.close(handle)
        raise RecoveryError('Archive files must be private regular files without aliases')
    return os.fdopen(handle, 'rb')


def _scan(fd, prefix, target, records, aliases):
    for name in sorted(os.listdir(fd)):
        relative = _safe_path(f'{prefix}/{name}', {'raw', 'reports'})
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            with closing_fd(os.open(name, _DIR_FLAGS, dir_fd=fd)) as child:
                _private_directory(child)
                if target is not None:
                    (target / relative).mkdir(mode=0o700)
                _scan(child, relative, target, records, aliases)
                if target is not None:
                    _sync_directory(target / relative)
        else:
            records[relative] = _copy_file(fd, name, None if target is None else target / relative,
                                           aliases=aliases)


@contextmanager
def closing_fd(fd):
    try:
        yield fd
    finally:
        os.close(fd)


def _copy_file(fd, name, target, *, aliases=None):
    with _open_file(fd, name, allow_internal_aliases=aliases is not None) as source:
        before = os.fstat(source.fileno())
        if aliases is not None and before.st_nlink > 1:
            aliases.setdefault((before.st_dev, before.st_ino), []).append(before.st_nlink)
        if target is None:
            digest = file_digest(source, 'sha256').hexdigest()
        else:
            copied = sha256()
            with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                           'wb') as dest:
                while chunk := source.read(CHUNK):
                    dest.write(chunk)
                    copied.update(chunk)
                dest.flush()
                os.fsync(dest.fileno())
            digest = copied.hexdigest()
            with target.open('rb') as dest:
                if file_digest(dest, 'sha256').hexdigest() != digest:
                    raise RecoveryError('Copied archive bytes did not verify')
        after = os.fstat(source.fileno())
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size, after.st_mtime_ns, after.st_ctime_ns
        ):
            raise RecoveryError('Archive input changed during copy')
        return dict(sha256=digest, bytes=after.st_size)


def _trees(fd, target, records, *, reports):
    aliases = {}
    for name in ('raw', 'reports') if reports else ('raw',):
        try:
            child = os.open(name, _DIR_FLAGS, dir_fd=fd)
        except FileNotFoundError:
            continue
        with closing_fd(child):
            _private_directory(child)
            if target is not None:
                (target / name).mkdir(mode=0o700)
            _scan(child, name, target, records, aliases)
            if target is not None:
                _sync_directory(target / name)
    if any(any(count != len(links) for count in links) for links in aliases.values()):
        raise RecoveryError('Archive tree contains a hard link to an external file')


def _check_db(root, records):
    uri = (root / DATABASE).absolute().as_uri() + '?mode=ro&immutable=1'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        if db.execute('PRAGMA integrity_check').fetchall() != [('ok',)] or db.execute(
            'PRAGMA foreign_key_check'
        ).fetchone() is not None:
            raise RecoveryError('SQLite integrity or foreign-key check failed')
        if db.execute('SELECT 1 FROM schema_migrations WHERE version=16').fetchone() is None:
            raise RecoveryError('Run coaching init to migrate the library before backup')
        originals = db.execute('SELECT relative_path,sha256,bytes FROM original_files')
        for path, digest, size in originals:
            _reference(records, path, digest, size)
        for table in ('coros_history_observations', 'live_fit_acquisitions', 'live_fit_intents'):
            for path, digest in db.execute(f'SELECT response_path,response_sha256 FROM {table}'):
                _reference(records, path, digest)
        for digest, size in db.execute('''SELECT i.sha256,i.bytes FROM live_fit_intents i
            WHERE NOT EXISTS (SELECT 1 FROM live_fit_intent_completions c WHERE c.intent_id=i.id)
        '''):
            path = f'raw/{digest}.fit'
            # An intent may commit before promotion. Its response above must still exist.
            if path in records:
                _reference(records, path, digest, size)


def _reference(records, path, digest, size=None):
    item = records.get(_safe_path(path, {'raw'}))
    if not item or digest != item['sha256'] or (size is not None and size != item['bytes']):
        raise RecoveryError('A retained database file reference is missing or mismatched')


def backup(store, destination, *, reports=False):
    """Call only with all other writers, including OAuth token rotation, quiesced."""
    destination = destination.absolute()
    if destination.is_relative_to(store.path.parent.absolute()):
        raise RecoveryError('Backup must be outside the live data directory')
    with _namespace(store, store.path.parent, lock=True) as namespace:
        with _new_directory(destination) as root:
            archived = root / DATABASE
            os.close(os.open(archived, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
            with store.read_connection() as source, closing(sqlite3.connect(archived)) as target:
                namespace.check()
                source.backup(target)
                target.execute('PRAGMA journal_mode=DELETE')
            records = {}
            _trees(namespace.data_fd, root, records, reports=reports)
            with ExitStack() as stack:
                fd = _open_data_directory(root, stack)
                records[DATABASE] = _copy_file(fd, DATABASE, None)
                _check_db(root, records)
                namespace.check()
                pending = root / '.manifest.pending'
                encoded = json.dumps(dict(version=1, files=records), sort_keys=True).encode()
                with os.fdopen(os.open(pending, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600),
                               'wb') as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
                pending.rename(root / MANIFEST)
                os.fsync(fd)
    return {'status': 'backup_verified', 'files': len(records)}


def restore(archive, destination):
    """Restore a verified archive without loading config, tokens, or provider callbacks."""
    archive, destination = archive.absolute(), destination.absolute()
    if destination.is_relative_to(archive):
        raise RecoveryError('Restore must be outside the archive')
    with ExitStack() as stack:
        archive_fd = _open_data_directory(archive, stack)
        with _open_file(archive_fd, MANIFEST) as manifest:
            document = json.load(manifest)
        expected = document.get('files') if isinstance(document, dict) else None
        if not isinstance(expected, dict) or document.get('version') != 1:
            raise RecoveryError('Invalid or incomplete archive manifest')
        for key in expected:
            if key != DATABASE:
                _safe_path(key, {'raw', 'reports'})
                if '/' not in key:
                    raise RecoveryError('Invalid archive entry')
        if set(os.listdir(archive_fd)) - {DATABASE, MANIFEST, 'raw', 'reports'}:
            raise RecoveryError('Unexpected archive entries')
        with _new_directory(destination) as root:
            records = {DATABASE: _copy_file(archive_fd, DATABASE, root / DATABASE)}
            _trees(archive_fd, root, records, reports=True)
            if records != expected:
                raise RecoveryError('Archive file hashes or inventory do not match')
            _check_db(root, records)
            # Empty isolated config; no inherited credentials are consulted here.
            config = root / 'offline-config.toml'
            os.close(os.open(config, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
            store = Store(root / DATABASE)
            with _namespace(store, root, lock=True) as namespace, namespace.connection() as db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('UPDATE sync_attempts SET enabled=0')
                db.execute('UPDATE auto_link_settings SET enabled=0 WHERE singleton=1')
                if db.execute('SELECT 1 FROM sync_attempts WHERE enabled<>0').fetchone() or (
                    db.execute('SELECT enabled FROM auto_link_settings').fetchone()[0] != 0
                ):
                    raise RecoveryError('Could not disable unattended modes in the clone')
            _sync_directory(root)
    return {'status': 'restored_offline', 'scheduled_sync': False, 'automatic_linking': False}


def add_arguments(sub):
    create = sub.add_parser('backup-local', help='archive a quiesced local library')
    create.add_argument('destination', type=Path)
    create.add_argument('--include-reports', action='store_true')
    recover = sub.add_parser('restore-local', help='verify and quarantine a local working clone')
    recover.add_argument('archive', type=Path)
    recover.add_argument('destination', type=Path)


def run(args):
    import sys

    from .config import Settings
    from .locks import ProcessLocked

    try:
        if args.command == 'backup-local':
            if args.data_dir is not None:
                store = Store(args.data_dir.expanduser() / DATABASE)
            else:
                settings = Settings.from_environment(load_provider_credentials=False)
                store = Store(settings.database_path)
            result = backup(store, args.destination.expanduser(), reports=args.include_reports)
        else:
            result = restore(args.archive.expanduser(), args.destination.expanduser())
        print(json.dumps(result))
        return 0
    except RecoveryError as exc:
        print(f'Local recovery failed: {exc}', file=sys.stderr)
    except ProcessLocked:
        print('Local recovery failed: writer lock unavailable', file=sys.stderr)
    except (OSError, ValueError, TypeError, sqlite3.Error, _Unresolved):
        print('Local recovery failed: unsafe, unavailable, or incomplete archive/storage',
              file=sys.stderr)
    return 1
