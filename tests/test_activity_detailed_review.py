import json
import socket
import struct
from hashlib import sha256

import pytest
from _evidence_support import START, definition, snapshot, stream
from test_activity_review import link
from test_match_decisions import assessment, execute
from test_match_suggestions import coro
from test_match_suggestions import strava as match_strava
from test_storage_safety import _fit_crc

from coaching import activity_detailed_review
from coaching.activity_review import review_activity
from coaching.cli import main
from coaching.fit_decode import strict_parser
from coaching.match_service import MatchError
from coaching.storage import Store

PRIVATE = 'synthetic provider notes and location'


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / 'coaching.sqlite3')
    store.migrate()
    return store


def fit_bytes():
    stamp = 1104624000
    u32, u8, u16 = (4, 0x86), (1, 0x02), (2, 0x84)
    data = definition(0, 20, [(253, *u32), (3, *u8), (4, *u8), (7, *u16), (0, 4, 0x85)])
    data += definition(1, 19, [(2, *u32), (253, *u32), (7, *u32), (8, *u32), (9, *u32)])
    for offset, hr, cadence, power in [(0, 120, 80, 200), (3, 150, 90, 230), (4, 180, 95, 300)]:
        data += b'\x00' + struct.pack('<IBBHi', stamp + offset, hr, cadence, power, 123456789)
    data += b'\x01' + struct.pack('<IIIII', stamp, stamp + 4, 4000, 3900, 1500)
    header = struct.pack('<BBHI4s', 14, 0x10, 0x0100, len(data), b'.FIT')
    header += struct.pack('<H', _fit_crc(header))
    body = header + data
    return body + struct.pack('<H', _fit_crc(body))


def enhanced_speed_fit_bytes():
    stamp = 1104624000
    u32 = (4, 0x86)
    records = definition(0, 20, [(253, *u32), (73, *u32)])
    records += b'\x00' + struct.pack('<II', stamp, 3000)
    records += b'\x00' + struct.pack('<II', stamp + 2, 4000)
    header = struct.pack('<BBHI4s', 14, 0x10, 0x0100, len(records), b'.FIT')
    header += struct.pack('<H', _fit_crc(header))
    body = header + records
    return body + struct.pack('<H', _fit_crc(body))


def retained_fit(store, *, data=None):
    label = 'synthetic-private-label'
    source = store.upsert_source('coros', label, {'labelId': label, 'sportType': 2}, sport='2')
    if data is None:
        data = fit_bytes()
    digest = sha256(data).hexdigest()
    raw = store.path.parent / 'raw'
    raw.mkdir(mode=0o700)
    target = raw / f'{digest}.fit'
    target.touch(mode=0o600)
    target.write_bytes(data)
    with store.connection() as db:
        db.execute("INSERT INTO original_files VALUES (?, NULL, 'coros_provided_fit', ?, ?, ?, ?)",
                   (digest, f'raw/{target.name}', START, strict_parser(), len(data)))
        db.execute('''INSERT INTO live_fit_acquisitions VALUES
                      (17, ?, ?, ?, '2', ?, ?, 'downloadActivityFitFiles', 'blob', ?, ?)''',
                   (source, digest, label, START, strict_parser(), digest, PRIVATE))
        db.execute('INSERT INTO live_fit_source_file_relations VALUES (?, ?, 17)', (source, digest))
        db.execute('INSERT INTO live_fit_current VALUES (?, ?, NULL)', (source, digest))
    return source, target


def retained_strava(store):
    meta = dict(id=123, sport_type='Ride', start_date=START, elapsed_time=4, moving_time=3,
                distance=15, trainer=False, name=PRIVATE, description=PRIVATE, device_watts=True,
                total_elevation_gain=6)
    source = store.upsert_source('strava', '123', meta)
    streams = dict(time=stream([0, 1, 4]), heartrate=stream([145, None, 155]),
                   watts=stream([150, 175, 185]), altitude=stream([270, 265, 273]),
                   cadence=stream([68, 72, 76], resolution='low'),
                   latlng=stream([[12.345678, 98.765432]] * 3),
                   moving=stream([True] * 3))
    return source, snapshot(store, source, meta, meta, streams), meta, streams


def test_confirmed_detailed_metrics_are_separate_offline_and_read_only(store, monkeypatch, capsys):
    strava, ref, _, _ = retained_strava(store)
    coros, target = retained_fit(store)
    legacy = store.upsert_source('coros', 'legacy-only', {})
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, coros, strava)
    with store.connection() as db:
        db.execute('UPDATE source_records SET activity_id=? WHERE id=?', (activity, legacy))
    before = [(path, path.read_bytes()) for path in (store.path, target)]

    def forbidden(*args, **kwargs):
        pytest.fail('review used network or a write connection')

    monkeypatch.setattr(socket, 'socket', forbidden)
    monkeypatch.setattr(Store, 'connection', forbidden)
    monkeypatch.setattr(Store, 'migrate', forbidden)
    args = ['--data-dir', str(store.path.parent), 'review-activity', str(activity)]
    monkeypatch.setenv('COACHING_CONFIG_PATH', str(store.path.parent / 'missing-config'))
    assert main([*args, '--json']) == 0
    first = capsys.readouterr()
    assert main([*args, '--json']) == 0 and capsys.readouterr() == first
    assert first.err == ''
    report = json.loads(first.out)
    assert report['canonical']['source_ids'] == [strava, coros]
    assert report['canonical']['values']['distance_m'] == 999
    assert [item['status'] for item in report['sources']] == ['unavailable', 'unavailable']
    strava_detail, fit = report['detailed_sources']
    assert strava_detail['input'] == {'strava_snapshot_id': ref}
    assert strava_detail['parser'] == 'strava-keyed-json-v1'
    assert strava_detail['fetches']['streams']['fetch_id'] > 0
    assert strava_detail['method']['power_source'] == 'device_reported'
    assert strava_detail['metrics']['heart_rate'] == dict(unit='bpm', sample_min=145,
                                                         sample_max=155, sample_mean=150)
    assert strava_detail['metrics']['power']['sample_mean'] == 170
    assert strava_detail['metrics']['elevation']['sample_min'] == 265
    assert strava_detail['metrics']['provider_reported_elevation_gain'] == dict(unit='m', value=6)
    assert strava_detail['coverage']['fields']['heart_rate']['invalid'] == 1
    cadence = strava_detail['coverage']['fields']['cadence']
    assert cadence['status'] == 'unaligned_or_downsampled_stream'
    assert 'cadence' not in strava_detail['metrics'] and strava_detail['laps'] == []
    assert fit['input'] == {'coros_fit_acquisition_id': 17}
    assert fit['parser'] == strict_parser()
    assert fit['coverage']['record_count'] == 3
    assert 'elevation' not in fit['metrics']['observed_intervals']['fields']
    fields = fit['metrics']['observed_intervals']['fields']
    assert fields['heart_rate'] == dict(unit='bpm', valid_seconds=4, weighted_mean=127.5)
    assert fields['power']['weighted_mean'] == 207.5
    assert fields['cadence']['weighted_mean'] == 82.5
    lap, = fit['laps']
    assert lap['source_metrics']['total_distance'] == dict(unit='m', value=15)
    assert lap['observed_intervals']['fields'] == fields
    assert main([*args, '--text']) == 0
    text = capsys.readouterr()
    assert not text.err
    for label in ('frozen summary', 'Primary source: None set', 'Provenance', '999 m',
                  'Observations: Unavailable', 'Strava stream metrics (unweighted samples)',
                  'Device reported', '150 bpm', 'Incompatible or downsampled stream',
                  'COROS FIT acquisition #17', 'FIT metrics (interval-weighted)',
                  'Record coverage', '127.5 bpm', 'Lap 1', 'Disagreements with frozen values'):
        assert label in text.out
    assert main([*args, '--text']) == 0 and capsys.readouterr() == text
    assert main(args) == 0 and capsys.readouterr() == text
    assert main([*args, '--json']) == 0 and capsys.readouterr() == first
    for out in (first.out, text.out):
        assert all(secret not in out for secret in (PRIVATE, 'latlng', '12.345678', '123456789',
                                                    str(target), target.name, 'private-label'))
    assert all(path.read_bytes() == content for path, content in before)
    assert not (store.path.parent / '.writer.lock').exists()


def test_unavailable_inputs_are_not_replaced_by_history(store, monkeypatch):
    strava, ref, meta, streams = retained_strava(store)
    coros, target = retained_fit(store)
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, strava, coros)
    new_ref = snapshot(store, strava, meta, meta, {**streams, 'watts': stream([205, 215, 225])})
    assert new_ref != ref
    fresh = review_activity(store, activity)['detailed_sources'][0]
    assert fresh['metrics']['power']['sample_mean'] == 215
    with store.connection() as db:
        db.execute('INSERT INTO match_strava_invalidations VALUES (?, ?, ?)',
                   (strava, 'streams', 1))
    other = target.with_name('unsafe-replacement.fit')
    other.write_bytes(target.read_bytes())
    target.unlink()
    target.symlink_to(other)
    monkeypatch.setattr(activity_detailed_review, 'review_fit',
                        lambda *args: pytest.fail('unsafe FIT reached decoder'))
    a, b = review_activity(store, activity)['detailed_sources']
    assert a == dict(source_id=strava, provider='strava', status='unavailable', input=None,
                     limitations=['no_current_input'])
    assert b['status'] == 'unavailable' and b['limitations'] == ['current_fit_unavailable']


def test_fit_pin_rechecked_after_review(store, monkeypatch):
    coros, target = retained_fit(store)
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, coros)
    review_fit = activity_detailed_review.review_fit

    def replace_after_read(path, source):
        review = review_fit(path, source)
        target.rename(target.with_suffix('.replaced'))
        return review

    monkeypatch.setattr(activity_detailed_review, 'review_fit', replace_after_read)
    detail, = review_activity(store, activity)['detailed_sources']
    assert detail['status'] == 'unavailable'
    assert detail['limitations'] == ['current_fit_unavailable']
    assert 'metrics' not in detail


def test_strava_metrics_do_not_use_incompatible_or_invalid_samples(store):
    strava, _, meta, _ = retained_strava(store)
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, strava)
    streams = dict(time=stream([0, 1, 4]), heartrate=stream([True, -10, None]),
                   cadence=stream([0, 80, 91]), altitude=stream([10, 20, 30], units=PRIVATE))
    snapshot(store, strava, meta, meta, streams)
    detail, = review_activity(store, activity)['detailed_sources']
    assert detail['metrics']['cadence']['sample_mean'] == 57
    assert set(detail['metrics']) == {'cadence', 'provider_reported_elevation_gain'}
    fields = detail['coverage']['fields']
    assert fields['heart_rate'] == dict(status='no_valid_samples', total=3, valid=0, invalid=3)
    assert fields['power'] == dict(status='missing_stream')
    assert fields['elevation'] == dict(status='invalid_stream_metadata')
    assert PRIVATE not in json.dumps(detail)


def test_enhanced_only_fit_reports_speed_and_both_coverage_fields(store):
    coros, _ = retained_fit(store, data=enhanced_speed_fit_bytes())
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, coros)

    detail, = review_activity(store, activity)['detailed_sources']
    fields = detail['coverage']['record_fields']
    assert fields['speed'] == dict(valid=0, missing=2, invalid=0)
    assert fields['enhanced_speed'] == dict(valid=2, missing=0, invalid=0)
    speed = detail['metrics']['observed_intervals']['fields']['speed']
    assert speed == dict(unit='m/s', valid_seconds=2, weighted_mean=3.0)


@pytest.mark.parametrize('basis', ['time', 'distance'])
def test_strava_screening_and_sampling_basis(store, basis):
    strava, _, meta, _ = retained_strava(store)
    activity = store.create_activity('cycling', START, 999)
    link(store, activity, strava)
    values = dict(time=[0, 1, 2, 4], heartrate=[140, 1, 160, 251],
                  watts=[200, 65_000, 300, 0], cadence=[0, 245, 90, 120])
    streams = {key: {**stream(data, resolution='high'), 'series_type': basis}
               for key, data in values.items()}
    detail_payload = {**meta, 'total_elevation_gain': 1_000_000_000_000}
    snapshot(store, strava, meta, detail_payload, streams)

    detail, = review_activity(store, activity)['detailed_sources']
    time_coverage = detail['coverage']['time']
    assert time_coverage['sampling_basis'] == basis
    assert time_coverage['resolution'] == 'high'
    assert detail['method']['stream_statistics'] == 'unweighted_valid_aligned_samples'
    assert detail['metrics'] == {
        'heart_rate': dict(unit='bpm', sample_min=140, sample_max=160, sample_mean=150),
        'power': dict(unit='W', sample_min=0, sample_max=300, sample_mean=500 / 3),
        'cadence': dict(unit='rpm', sample_min=0, sample_max=120, sample_mean=70),
    }
    for field, valid in (('heart_rate', 2), ('power', 3), ('cadence', 3)):
        assert detail['coverage']['fields'][field] == dict(
            status='available', total=4, valid=valid, invalid=4 - valid,
        )


def test_unconfirmed_candidate_and_inactive_activity_do_not_contribute(store):
    strava, _ = match_strava(store)
    confirmed = coro(store, 'confirmed')
    unconfirmed = coro(store, 'unconfirmed')
    assert assessment(store, strava, unconfirmed) > 0
    activity = execute(store, 'confirm', assessment(store, strava, confirmed))['activity_id']
    sources = review_activity(store, activity)['detailed_sources']
    assert [item['source_id'] for item in sources] == [strava, confirmed]
    assert sources[1]['limitations'] == ['current_fit_unavailable']
    execute(store, 'unlink', confirmed)
    execute(store, 'unlink', strava)
    with pytest.raises(MatchError, match='inactive'):
        review_activity(store, activity)
