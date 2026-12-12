"""Read-only inventory of unregistered FIT-shaped entries, not recovery evidence."""

import hashlib
import os
import re
import sqlite3
from contextlib import ExitStack

from .fit import MAX_FIT_BYTES
from .legacy_fit import _DIGEST, LegacyFitStorageError, _private_db
from .live_fit import LiveFitError, _directory, _namespace

MAX_ENTRIES = 4096
PAGE_ENTRIES = 128
MAX_DB_BYTES = 128 * 1024 * 1024
_CURSOR = re.compile(r'([0-9a-f]{32})\.([1-9][0-9]{0,3})')


class InventoryChanged(LiveFitError):
    """Discard the page and restart without a cursor."""


class InventoryJournal(LiveFitError):
    """The inventory cannot take a snapshot while journal data is present."""


def _cursor(value):
    if value is None:
        return None, 0
    match = _CURSOR.fullmatch(value) if isinstance(value, str) else None
    if not match or int(match[2]) >= MAX_ENTRIES:
        raise ValueError('invalid_cursor')
    return match[1], int(match[2])


def _stamp(directory):
    info = os.fstat(directory.fd)
    key = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)
    return hashlib.blake2s(repr(key).encode(), digest_size=16).hexdigest()


def _sidecars(namespace):
    for suffix in ('-wal', '-journal', '-shm'):
        try:
            info = os.stat(namespace.store.path.name + suffix, dir_fd=namespace.data_fd,
                           follow_symlinks=False)
        except FileNotFoundError:
            continue
        if not _private_db(info) or (suffix != '-shm' and info.st_size != 0):
            raise InventoryJournal('FIT inventory requires safe, checkpointed storage')


def _db_stamp(namespace):
    try:
        namespace.check()
    except LegacyFitStorageError:
        raise InventoryChanged('FIT inventory changed; restart without a cursor') from None
    info = os.fstat(namespace.db_fd)
    return info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _snapshot(namespace, files):
    """Copy the pinned file, never open the database pathname with SQLite."""
    before = _db_stamp(namespace)
    _sidecars(namespace)
    size = before[0]
    if not 100 <= size <= MAX_DB_BYTES:
        raise LiveFitError('FIT inventory database exceeds snapshot bounds or is invalid')
    data = os.pread(namespace.db_fd, size, 0)
    _sidecars(namespace)
    if len(data) != size or _db_stamp(namespace) != before:
        raise InventoryChanged('FIT inventory changed; restart without a cursor')
    if not data.startswith(b'SQLite format 3\x00') or data[18:20] not in (b'\x01\x01', b'\x02\x02'):
        raise LiveFitError('FIT inventory database header is invalid')
    # SQLite cannot deserialize a WAL-mode image directly. After checking for a
    # nonempty WAL, set rollback mode in the in-memory copy only.
    if data[18:20] == b'\x02\x02':
        data = data[:18] + b'\x01\x01' + data[20:]
    db = sqlite3.connect(':memory:')
    files.callback(db.close)
    if not hasattr(db, 'deserialize'):
        raise LiveFitError('FIT inventory requires SQLite deserialize support')
    db.deserialize(data)
    db.execute('PRAGMA temp_store=MEMORY')
    db.execute('PRAGMA trusted_schema=OFF')
    db.execute('PRAGMA query_only=ON')
    return db, before


def _inspect(db, raw, entry, entry_id):
    name = entry.name
    if len(name) != 68 or not name.endswith('.fit') or not _DIGEST.fullmatch(name[:-4]):
        return None
    try:
        info = os.stat(name, dir_fd=raw.fd, follow_symlinks=False)
    except FileNotFoundError:
        raise InventoryChanged('FIT inventory changed; restart without a cursor') from None
    if not _private_db(info) or not 0 < info.st_size <= MAX_FIT_BYTES:
        return None
    digest = name[:-4]
    if db.execute(
        'SELECT 1 FROM original_files WHERE sha256=? OR relative_path=? LIMIT 1',
        (digest, f'raw/{name}'),
    ).fetchone():
        return None
    has_intent = db.execute(
        'SELECT 1 FROM live_fit_intents WHERE sha256=? LIMIT 1', (digest,),
    ).fetchone()
    return {'entry_id': entry_id, 'reason': (
        'intent_filename_match' if has_intent else 'no_retained_intent_reference'
    )}


def inventory_fit_orphans(store, *, limit=5, cursor=None):
    """At most 4097 directory entries consumed per call, including replay and lookahead."""
    previous, offset = _cursor(cursor)
    if type(limit) is not int or not 1 <= limit <= 20:
        raise ValueError('invalid_limit')
    with _namespace(store, store.path.parent, lock=True) as namespace, ExitStack() as files:
        raw = _directory(namespace.data_fd, 'raw', files)
        stamp = _stamp(raw)
        if previous is not None and previous != stamp:
            raise InventoryChanged('FIT inventory changed; restart without a cursor')
        db, db_stamp = _snapshot(namespace, files)
        if not db.execute('SELECT 1 FROM schema_migrations WHERE version=13').fetchone():
            raise LiveFitError('FIT inventory requires schema 13')
        outcomes = []
        visited = inspected = 0
        with os.scandir(raw.fd) as entries:
            for entry in entries:
                visited += 1
                if visited <= offset:
                    continue
                if visited > MAX_ENTRIES or inspected >= PAGE_ENTRIES or len(outcomes) == limit:
                    break  # Count the lookahead but do not inspect its metadata.
                inspected += 1
                if outcome := _inspect(db, raw, entry, f'{stamp}.{visited}'):
                    outcomes.append(outcome)
        try:
            raw.check()
        except LiveFitError:
            raise InventoryChanged('FIT inventory changed; restart without a cursor') from None
        _sidecars(namespace)
        if stamp != _stamp(raw) or _db_stamp(namespace) != db_stamp or visited < offset:
            raise InventoryChanged('FIT inventory changed; restart without a cursor')
        position = offset + inspected
        more = visited > position
        return {'outcomes': outcomes, 'scanned_entries': inspected, 'visited_entries': visited,
                'next_cursor': f'{stamp}.{position}' if more and position < MAX_ENTRIES else None,
                'scan_capped': more and position >= MAX_ENTRIES}
