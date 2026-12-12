import os
import sqlite3
from contextlib import closing, contextmanager

import pytest
from test_coros_maintenance import cli

from coaching import fit_orphans
from coaching.storage import Store


@pytest.fixture
def store(tmp_path):
    (tmp_path / 'raw').mkdir(mode=0o700)
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    return store


def sidecars(store):
    return {path.name: path.read_bytes() for path in store.path.parent.glob('coaching.sqlite3-*')}


@pytest.mark.parametrize('journal', ['wal', 'delete'])
def test_inventory_never_creates_sidecars(store, journal):
    with closing(sqlite3.connect(store.path)) as db:
        assert db.execute(f'PRAGMA journal_mode={journal}').fetchone() == (journal,)
    assert sidecars(store) == {}
    before = store.path.read_bytes()
    assert fit_orphans.inventory_fit_orphans(store)['outcomes'] == []
    assert sidecars(store) == {} and store.path.read_bytes() == before


def test_inventory_refuses_live_wal_without_modifying_it(store, capsys):
    with closing(sqlite3.connect(store.path)) as db, db:
        db.execute("INSERT INTO state VALUES ('synthetic', '{}', 'unused')")
        db.commit()
        before = sidecars(store)
        assert before['coaching.sqlite3-wal']
        assert cli(store.path.parent, 'fit-orphans') == 1
        report = capsys.readouterr()
        assert report.err.strip() == 'inventory_requires_checkpointed_storage' and not report.out
        assert sidecars(store) == before


@pytest.mark.parametrize('mutation', ['rename_db', 'create_wal'])
def test_snapshot_race_refuses_page(store, capsys, monkeypatch, mutation):
    read = os.pread

    def change(fd, size, offset):
        data = read(fd, size, offset)
        if mutation == 'rename_db':
            store.path.rename(store.path.with_name('moved'))
            store.path.touch(mode=0o600)
        else:
            wal = store.path.with_name(store.path.name + '-wal')
            wal.touch(mode=0o600)
            wal.write_bytes(b'synthetic')
        return data

    monkeypatch.setattr(os, 'pread', change)
    assert cli(store.path.parent, 'fit-orphans') == 1
    report = capsys.readouterr()
    assert not report.out
    assert report.err.strip() == (
        'inventory_restart_required' if mutation == 'rename_db'
        else 'inventory_requires_checkpointed_storage'
    )


def test_scan_counts_replay_in_exact_per_call_limit(store, monkeypatch, capsys):
    raw = store.path.parent / 'raw'
    for i in range(4098):
        (raw / str(i)).touch()
    real_scan = os.scandir
    yielded = 0

    @contextmanager
    def scan(fd):
        with real_scan(fd) as entries:
            def counted():
                nonlocal yielded
                for entry in entries:
                    yielded += 1
                    yield entry

            yield counted()

    with monkeypatch.context() as patch:
        patch.setattr(os, 'scandir', scan)
        first = fit_orphans.inventory_fit_orphans(store)
        assert first['scanned_entries'] == 128 and first['visited_entries'] == yielded == 129
        cursor = first['next_cursor']
        for page in range(2, 33):
            yielded = 0
            result = fit_orphans.inventory_fit_orphans(store, cursor=cursor)
            assert result['visited_entries'] == yielded == 128 * page + 1
            assert result['scanned_entries'] == 128
            cursor = result['next_cursor']
        assert result['scan_capped'] and cursor is None
    (raw / '0').rename(raw / 'renamed')
    assert cli(store.path.parent, 'fit-orphans', '--cursor', first['next_cursor']) == 1
    report = capsys.readouterr()
    assert report.err.strip() == 'inventory_restart_required' and not report.out
