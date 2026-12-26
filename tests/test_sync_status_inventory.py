from coaching.storage import Store
from coaching.sync import Scheduler


def test_status_includes_unconfigured_providers_without_creating_rows(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    scheduler = Scheduler(store, tmp_path / '.writer.lock')

    status = scheduler.status()
    assert set(status) == {'strava', 'coros'}
    for provider, entry in status.items():
        assert entry == {
            'provider': provider, 'enabled': False, 'configured': False,
            'next_due_at': None, 'retry_after_at': None, 'retry_count': 0,
            'last_started_at': None, 'last_outcome': None,
        }
    with store.connection() as db:
        assert db.execute('SELECT COUNT(*) FROM sync_attempts').fetchone()[0] == 0

    scheduler.set_enabled('coros', True)
    with store.connection() as db:
        before = [tuple(row) for row in db.execute('SELECT * FROM sync_attempts')]
    status = scheduler.status()
    assert status['coros']['enabled'] is True
    assert status['coros']['configured'] is True
    assert status['strava']['enabled'] is False
    assert status['strava']['configured'] is False
    with store.connection() as db:
        assert [tuple(row) for row in db.execute('SELECT * FROM sync_attempts')] == before

    scheduler.set_enabled('strava', False)
    status = scheduler.status()
    assert status['strava']['configured'] is True
    assert status['strava']['enabled'] is False
