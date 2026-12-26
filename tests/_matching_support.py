"""Synthetic providers and shared setup for the matching integration tests."""

import base64
import json
import struct
from datetime import date
from functools import partial

import httpx
import pytest
from _evidence_support import START, definition, stream, workout_fit
from test_coros_commands import TOOLS
from test_storage_safety import _fit_crc

from coaching import provider_jobs
from coaching.coros_commands import CorosCommands
from coaching.coros_queue import sync_coros
from coaching.locks import exclusive_lock
from coaching.match_output import current_listing
from coaching.oauth import TokenStore
from coaching.storage import Store
from coaching.strava import StravaClient
from coaching.strava_commands import sync_strava

LABEL = 'synthetic-private-coros-label'
TITLE = 'synthetic-private-workout-title'
REMOTE_ID = 7891234567


def ride_fit():
    stamp = 1104624000
    u32, u8, enum = (4, 0x86), (1, 0x02), (1, 0x00)
    data = definition(0, 20, [(253, *u32), (5, *u32), (3, *u8)])
    data += definition(1, 21, [(253, *u32), (0, *enum), (1, *enum)])
    data += definition(2, 18, [(2, *u32), (253, *u32), (7, *u32), (8, *u32),
                              (9, *u32), (5, *enum), (6, *enum)])
    data += b'\x01' + struct.pack('<IBB', stamp, 0, 0)
    for i in range(121):
        data += b'\x00' + struct.pack('<IIB', stamp + i, i * 500, 120)
    data += b'\x01' + struct.pack('<IBB', stamp + 120, 0, 4)
    data += b'\x02' + struct.pack('<IIIIIBB', stamp, stamp + 120, 120000, 120000, 60000, 2, 7)
    header = struct.pack('<BBHI4s', 14, 0x10, 0x100, len(data), b'.FIT')
    body = header + struct.pack('<H', _fit_crc(header)) + data
    return body + struct.pack('<H', _fit_crc(body))


@pytest.fixture
def local(tmp_path, monkeypatch):
    (tmp_path / 'raw').mkdir(mode=0o700)
    (tmp_path / 'tmp').mkdir(mode=0o700)
    (tmp_path / 'tokens').mkdir(mode=0o700)
    (tmp_path / 'tokens/coros-mcp.json').touch()
    (tmp_path / 'raw/coros-mcp-tools.json').write_text(json.dumps({'tools': TOOLS}))
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    calls = []
    controls = dict(hr=120, stream_status=200, start=START, discovery_status=200, bad_fit=False)
    meta = dict(id=REMOTE_ID, sport_type='Ride', elapsed_time=120, moving_time=120,
                distance=600, trainer=False, name=TITLE)

    def http(request):
        path = request.url.path
        calls.append(path)
        assert request.method == 'GET'
        data = dict(meta, start_date=controls['start'])
        if path.endswith('/athlete/activities'):
            return httpx.Response(controls['discovery_status'], json=[data])
        if path.endswith(f'/activities/{REMOTE_ID}'):
            return httpx.Response(200, json=data)
        assert path.endswith(f'/activities/{REMOTE_ID}/streams')
        values = dict(time=stream(list(range(121))), moving=stream([True] * 121),
                      distance=stream([i * 5 for i in range(121)]),
                      heartrate=stream([controls['hr']] * 121))
        return httpx.Response(controls['stream_status'], json=values)

    tokens = TokenStore(tmp_path / 'tokens/strava.json')
    tokens.save('strava', {'access_token': 'synthetic-private-token', 'expires_at': 9_999_999_999})
    transport = httpx.Client(transport=httpx.MockTransport(http))
    client = StravaClient('fixture', 'fixture', tokens, transport)

    def invoke(operation):
        calls.append(operation.tool_name)
        if operation.tool_name == 'querySportRecords':
            records = ([{'labelId': 'first-bad', 'sportType': 200}] if controls['bad_fit'] else [])
            return {'structuredContent': {'activities': [*records,
                    {'labelId': LABEL, 'sportType': 200}]}}
        assert operation.tool_name == 'downloadActivityFitFiles'
        label = operation.arguments['labelId']
        data = workout_fit(developer_clock='compressed') if label == 'first-bad' else ride_fit()
        return {'content': [{'type': 'resource', 'resource': {
            'mimeType': 'application/octet-stream', 'blob': base64.b64encode(data).decode(),
        }}]}

    monkeypatch.setattr(provider_jobs, 'StravaClient', lambda *args: client)
    monkeypatch.setattr(provider_jobs, 'invoke_coros_operation',
                        lambda _, operation, **kw: invoke(operation))
    return store, client, invoke, controls, calls


def strava(store, client):
    return sync_strava(client, store, after=1735516800, before=1735776000,
                       lock=partial(exclusive_lock, store.path.parent / '.writer.lock'))


def coros(store, invoke):
    commands = CorosCommands(store.path.parent, store, invoke)
    return sync_coros(commands, start=date(2025, 1, 1), end=date(2025, 1, 2))


def pair(store):
    return current_listing(store, include_resolved=True)['assessments'][0]


def links(store):
    with store.connection() as db:
        return db.execute('SELECT count(*) FROM source_links').fetchone()[0]
