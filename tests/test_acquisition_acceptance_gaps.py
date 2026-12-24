"""Acceptance regressions using synthetic provider responses only."""

import json

from _strava_queue_support import local as local
from _strava_queue_support import rows, run, summary

from coaching.cli import main
from coaching.storage import Store
from coaching.sync import Scheduler


def test_strava_sync_persists_summary_detail_and_nine_streams(local):
    store, _, client = local
    values = {
        'time': [0, 1], 'distance': [0, 3], 'latlng': [[1, 2], [1.1, 2.1]],
        'altitude': [10, 11], 'heartrate': [100, 101], 'velocity_smooth': [2, 3],
        'cadence': [80, 81], 'watts': [150, 151], 'moving': [True, True],
    }
    streams = {
        key: {'type': key, 'data': data, 'series_type': 'time',
              'resolution': 'high', 'original_size': 2}
        for key, data in values.items()
    }
    activity = summary(1)
    detail = {**activity, 'name': 'synthetic activity'}
    provider = client([activity], detail, streams)
    report = run(provider, store)
    assert report['persisted'] == 1
    assert len(provider.http.calls) == 3
    params = provider.http.calls[-1][2]
    assert set(params['keys'].split(',')) == set(values)
    assert params['key_by_type'] == 'true'

    reopened = Store(store.path)
    acquisitions = dict(rows(reopened, 'SELECT component, raw_json FROM component_acquisitions'))
    assert set(acquisitions) == {'summary', 'detail', 'streams'}
    assert json.loads(acquisitions['summary']) == activity
    assert json.loads(acquisitions['detail']) == detail
    retained = json.loads(acquisitions['streams'])
    assert retained == streams
    assert set(retained) == set(values) and len(retained) == 9
    assert all(len(stream['data']) == 2 and stream['original_size'] == 2
               and stream['series_type'] == 'time' and stream['resolution'] == 'high'
               for stream in retained.values())
    jobs = rows(reopened, 'SELECT component, state FROM strava_component_jobs ORDER BY component')
    assert jobs == [('detail', 'completed'), ('streams', 'completed')]


def test_sync_status_errors_redact_malformed_sensitive_provider_data(local, monkeypatch, capsys):
    store, _, client = local
    sentinel = 'synthetic-sensitive-provider-secret'
    scheduler = Scheduler(store, store.path.parent / '.writer.lock')
    scheduler.set_enabled('strava', True)
    malformed = {'id': sentinel, 'start_date': sentinel, 'name': sentinel}
    result = scheduler.run_due({'strava': lambda: run(client([malformed]), store)},
                               include_reports=True)
    assert result['strava']['outcome'] == 'failed'
    assert result['strava']['report']['provider_failure'] == 'invalid_activity_id'
    assert sentinel not in json.dumps(result)

    monkeypatch.setattr('coaching.cli.Store', lambda path: store)
    assert main(['--data-dir', str(store.path.parent), 'sync', 'status']) == 0
    output = capsys.readouterr()
    assert sentinel not in output.out + output.err
    status = json.loads(output.out)['strava']
    assert status['last_outcome'] == 'failed'
    assert status['report']['provider_failure'] == 'invalid_activity_id'
    assert output.err == ''
