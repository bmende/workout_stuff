import json
import socket
from contextlib import nullcontext
from hashlib import sha256

import pytest
from _evidence_support import START, payloads, snapshot
from _evidence_support import store as store
from _pytest.monkeypatch import MonkeyPatch

from coaching import storage, strava_snapshots
from coaching.acquisition_storage import json_text
from coaching.cli import main
from coaching.evidence_service import build_evidence, reprocess_strava
from coaching.match_service import _input
from coaching.match_work import drain_matching
from coaching.normalized_evidence import EvidenceError
from coaching.storage import Store
from coaching.strava_commands import reset_strava_components


def _rows(store, sql):
    with store.connection() as db:
        return [tuple(row) for row in db.execute(sql)]


@pytest.fixture
def legacy(tmp_path, request):
    instance = Store(tmp_path / 'coaching.sqlite3')
    summary, detail, streams = payloads()
    streams['time']['series_type'] = 'distance'
    streams['time']['data'][-1] = getattr(request, 'param', 25)
    with MonkeyPatch.context() as patch:
        patch.setattr(storage, 'SCHEMA_VERSION', 13)
        instance.migrate()
        source = instance.upsert_source('strava', '123', summary)
        # Reproduce the schema-13 gate: the immutable distance-basis endpoint was NULL.
        patch.setattr(strava_snapshots, '_time_end', lambda payload: None)
        with instance.connection() as db:
            for role, data in zip(('summary', 'detail', 'streams'), (summary, detail, streams),
                                  strict=True):
                acq = instance.record_acquisition(source, role, data, matching_inputs={},
                                                  parser_version='test',
                                                  normalizer_version='raw-only',
                                                  promote=role == 'summary', connection=db)
                bindings = (strava_snapshots.metadata_bindings(db, source) if role == 'streams'
                            else (None, None))
                strava_snapshots.append_fetch(db, source, role, acq.acquisition_id, '123', data,
                                             START, started_at=START, bindings=bindings)
    return instance, source, streams


def test_cli_replays_schema_13_without_network_or_history_mutation(legacy, monkeypatch, capsys):
    instance, source, streams = legacy
    fetches = _rows(instance, 'SELECT * FROM strava_fetches ORDER BY id')
    raw = _rows(instance, 'SELECT * FROM component_acquisitions ORDER BY id')
    heads = _rows(instance, 'SELECT * FROM strava_last_good_fetches ORDER BY component')
    assert _rows(instance, 'SELECT max(version) FROM schema_migrations') == [(13,)]
    endpoint_sql = "SELECT time_end_seconds FROM strava_fetches WHERE component='streams'"
    assert _rows(instance, endpoint_sql) == [(None,)]
    assert strava_snapshots.current_strava_snapshot(instance, source) is None

    def no_network(*args, **kwargs):
        pytest.fail('network access during local replay')

    monkeypatch.setattr(socket.socket, 'connect', no_network)
    monkeypatch.setenv('COACHING_DATA_DIR', str(instance.path.parent))
    assert main(['evidence', 'reprocess-strava', str(source)]) == 0
    result = json.loads(capsys.readouterr().out)
    current = strava_snapshots.current_strava_snapshot(instance, source)
    assert result == [dict(source_id=source, status='derived', snapshot_id=current['id'])]
    assert _rows(instance, 'SELECT max(version) FROM schema_migrations') == [(15,)]
    assert _rows(instance, 'SELECT * FROM strava_fetches ORDER BY id') == fetches
    assert _rows(instance, 'SELECT * FROM component_acquisitions ORDER BY id') == raw
    assert _rows(instance, 'SELECT * FROM strava_last_good_fetches ORDER BY component') == heads
    assert _rows(instance, 'SELECT derivation_version, derived_time_end_seconds '
                           'FROM strava_coherent_snapshots') == [('strava-retained-time-v1', 25)]
    assert _rows(instance, 'SELECT evidence_state FROM match_work') == [('pending',)]
    digests = [value for value, in _rows(
        instance, 'SELECT evidence_sha256 FROM strava_fetches ORDER BY id')]
    assert current['input_fingerprint'] == sha256(
        json_text(['strava-anchor-inputs-v1', *digests]).encode()).hexdigest()
    ((retained_raw,),) = _rows(
        instance, "SELECT raw_json FROM component_acquisitions WHERE component='streams'")
    assert json.loads(retained_raw) == streams
    evidence = build_evidence(instance, source, strava_snapshot_id=current['id'])
    assert evidence.rules_version == 'normalized-evidence-v4'
    assert 'distance_alignment_unverified' in evidence.limitations
    assert reprocess_strava(instance, [source])[0]['status'] == 'already_current'


def _refresh_metadata(instance, source, role, **changes):
    original = payloads()[0 if role == 'summary' else 1]
    data = {**original, **changes}
    with instance.connection() as db:
        acq = instance.record_acquisition(
            source, role, data, matching_inputs={}, parser_version='test',
            normalizer_version='raw-only', promote=role == 'summary', connection=db,
        )
        strava_snapshots.append_fetch(db, source, role, acq.acquisition_id, '123', data,
                                     START, started_at=START)


@pytest.mark.parametrize('role', ['detail', 'summary'])
def test_replayed_snapshot_rolls_forward_after_title_only_refresh(legacy, role):
    instance, source, _ = legacy
    result, = reprocess_strava(instance, [source], migrate=True)
    assert result['status'] == 'derived'
    assert drain_matching(instance)['evidence'] == {'detailed': 1}
    before = strava_snapshots.current_strava_snapshot(instance, source)
    _refresh_metadata(instance, source, role, name='Refreshed synthetic title')
    after = strava_snapshots.current_strava_snapshot(instance, source)
    assert after is not None and after['id'] != before['id']
    assert after[f'{role}_fetch_id'] != before[f'{role}_fetch_id']
    assert after['streams_fetch_id'] == before['streams_fetch_id']
    assert after['input_fingerprint'] == before['input_fingerprint']
    assert drain_matching(instance)['evidence'] == {'detailed': 1}
    assert _rows(instance, 'SELECT derived_time_end_seconds FROM strava_coherent_snapshots '
                           'ORDER BY id') == [(25,), (25,)]
    assert _rows(instance, "SELECT time_end_seconds FROM strava_fetches "
                           "WHERE component='streams'") == [(None,)]


def test_title_refresh_preserves_streams_reset_latch(legacy):
    instance, source, _ = legacy
    assert reprocess_strava(instance, [source], migrate=True)[0]['status'] == 'derived'
    assert drain_matching(instance)['evidence'] == {'detailed': 1}
    with instance.connection() as db:
        db.execute("INSERT INTO strava_component_jobs (source_id,component,state,due_at) "
                   "VALUES (?,'streams','blocked',0)", (source,))
    reset_strava_components(instance, source_ids=[source], components=['streams'], lock=nullcontext)
    _refresh_metadata(instance, source, 'detail', name='Changed after reset')
    assert _rows(instance, "SELECT state FROM strava_component_jobs WHERE component='streams'") == [
        ('pending',)]
    assert _rows(instance, 'SELECT component FROM match_strava_invalidations') == [('streams',)]
    assert not _rows(instance, 'SELECT id FROM match_strava_head')
    assert drain_matching(instance)['evidence'] == {'no_current_input': 1}


@pytest.mark.parametrize('role', ['detail', 'summary'])
def test_existing_derivation_does_not_revive_after_anchor_reversion(legacy, role):
    instance, source, _ = legacy
    assert reprocess_strava(instance, [source], migrate=True)[0]['status'] == 'derived'
    for elapsed in (24, 30):
        _refresh_metadata(instance, source, role, elapsed_time=elapsed)
        assert strava_snapshots.current_strava_snapshot(instance, source) is None
    assert _rows(instance, 'SELECT count(*) FROM strava_coherent_snapshots') == [(1,)]
    assert drain_matching(instance)['evidence'] == {'no_current_input': 1}


@pytest.mark.parametrize('legacy', [31], indirect=True)
def test_retained_endpoint_cannot_exceed_elapsed(legacy):
    instance, source, _ = legacy
    result, = reprocess_strava(instance, [source], migrate=True)
    assert result['status'] == 'invalid_time'
    _refresh_metadata(instance, source, 'detail', name='Refreshed synthetic title')
    assert not _rows(instance, 'SELECT id FROM strava_coherent_snapshots')


def test_derivation_cannot_transfer_to_another_streams_fetch(legacy, monkeypatch):
    instance, source, streams = legacy
    assert reprocess_strava(instance, [source], migrate=True)[0]['status'] == 'derived'
    with monkeypatch.context() as patch, instance.connection() as db:
        patch.setattr(strava_snapshots, '_time_end', lambda payload: None)
        earlier = strava_snapshots.last_good(db, source, 'streams')
        strava_snapshots.append_fetch(
            db, source, 'streams', earlier['acquisition_id'], '123', streams, START,
            bindings=strava_snapshots.metadata_bindings(db, source),
        )
    _refresh_metadata(instance, source, 'detail', name='Refreshed synthetic title')
    assert strava_snapshots.current_strava_snapshot(instance, source) is None
    assert _rows(instance, 'SELECT count(*) FROM strava_coherent_snapshots') == [(1,)]


def test_carry_forward_rechecks_retained_stream_sha(legacy):
    instance, source, _ = legacy
    assert reprocess_strava(instance, [source], migrate=True)[0]['status'] == 'derived'
    with instance.connection() as db:
        # Simulate corruption without changing the decoded value or endpoint.
        db.execute('DROP TRIGGER component_acquisitions_no_update')
        db.execute("UPDATE component_acquisitions SET raw_json=raw_json || ' ' "
                   "WHERE component='streams'")
    _refresh_metadata(instance, source, 'detail', name='Updated after corruption')
    assert strava_snapshots.current_strava_snapshot(instance, source) is None
    assert _rows(instance, 'SELECT count(*) FROM strava_coherent_snapshots') == [(1,)]


def test_replay_refuses_previous_binding_generation_even_when_anchor_restored(legacy):
    instance, source, _ = legacy
    instance.migrate()
    _, detail, _ = payloads()
    with instance.connection() as db:
        for elapsed in (31, 30):
            detail['elapsed_time'] = elapsed
            acq = instance.record_acquisition(source, 'detail', detail, matching_inputs={},
                                                  parser_version='test',
                                                  normalizer_version='raw-only',
                                              promote=False, connection=db)
            strava_snapshots.append_fetch(db, source, 'detail', acq.acquisition_id, '123', detail,
                                         START, started_at=START)
    assert reprocess_strava(instance, [source]) == [
        dict(source_id=source, status='unverified_inputs', snapshot_id=None)]
    assert strava_snapshots.current_strava_snapshot(instance, source) is None


def test_new_distance_basis_fetch_can_make_a_snapshot_without_replay(store):
    summary, detail, streams = payloads()
    streams['time']['series_type'] = 'distance'
    source = store.upsert_source('strava', '123', summary)
    assert snapshot(store, source, summary, detail, streams)
    endpoint_sql = "SELECT time_end_seconds FROM strava_fetches WHERE component='streams'"
    assert _rows(store, endpoint_sql) == [(25,)]
    assert _rows(store, 'SELECT derivation_version FROM strava_coherent_snapshots') == [(None,)]


@pytest.mark.parametrize('basis', [None, 'unknown'])
def test_snapshot_time_gate_rejects_explicit_unrecognized_basis(basis):
    _, _, streams = payloads()
    streams['time']['series_type'] = basis
    assert strava_snapshots._time_end(streams) is None


@pytest.mark.parametrize('selection', [[], [1, 1], [True], [0], list(range(1, 22))])
def test_replay_selection_is_explicit_and_bounded(store, selection):
    with pytest.raises(EvidenceError, match='distinct positive local'):
        reprocess_strava(store, selection)


def test_unchanged_time_basis_matching_fingerprint_but_v3_no_longer_current(store):
    summary, detail, streams = payloads()
    source = store.upsert_source('strava', '123', summary)
    ref = snapshot(store, source, summary, detail, streams)
    with MonkeyPatch.context() as patch:
        patch.setattr('coaching.evidence_service.RULES_VERSION', 'normalized-evidence-v3')
        old = build_evidence(store, source, strava_snapshot_id=ref)
    with store.connection() as db:
        stale = _input(db, source, 'strava')
        assert 'normalized_evidence_unusable' in stale.limitations
        assert not stale.data['time_s']
    new = build_evidence(store, source, strava_snapshot_id=ref)
    assert new.id != old.id and new.fingerprint == old.fingerprint
    with store.connection() as db:
        assert _input(db, source, 'strava').normalized == new.id
    assert _rows(store, 'SELECT rules_version FROM normalized_evidence_versions ORDER BY id') == [
        ('normalized-evidence-v3',), ('normalized-evidence-v4',)]
