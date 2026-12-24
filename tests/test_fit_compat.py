import json
import struct
from datetime import UTC, datetime

import pytest
from _evidence_support import definition, workout_fit
from garmin_fit_sdk import Decoder
from test_coros_fit_delivery import PAIR, embedded_fit
from test_coros_fit_delivery import live as delivery_fixture
from test_fit_recovery import counts, fit_path, interrupt
from test_storage_safety import _fit_crc

from coaching.cli import _print_fit_review, main
from coaching.coros_fit import fetch_selected_fit
from coaching.coros_queue import sync_coros
from coaching.evidence_service import build_evidence
from coaching.fit import import_fit, review_fit
from coaching.fit_decode import FitDecodeError, compat_parser, decode_fit, strict_parser
from coaching.fit_evidence import decode_fit_evidence
from coaching.live_fit import FitRecoveryOutcome, recover_fit_intents
from coaching.normalized_evidence import EvidenceError


def envelope(body):
    header = struct.pack('<BBHI4s', 14, 0x20, 0x0100, len(body), b'.FIT')
    header += struct.pack('<H', _fit_crc(header))
    return header + body + struct.pack('<H', _fit_crc(header + body))


def compat_fit(*, global_number=21, field=3, developer_clock=None, trailing=b''):
    body = workout_fit(developer_clock=developer_clock)[14:-2]
    start = b'\x01' + struct.pack('<IBB', 1104624000, 0, 0)
    stop = b'\x01' + struct.pack('<IBB', 1104624028, 0, 4)
    body = definition(10, global_number, [(253, 4, 0x86), (0, 1, 0), (1, 1, 0),
                                           (field, 1, 0x86), (4, 1, 2)]) + body
    body = body.replace(start, b'\x0a' + struct.pack('<IBBBB', 1104624000, 0, 0, 1, 0), 1)
    body = body.replace(stop, b'\x0a' + struct.pack('<IBBBB', 1104624028, 0, 4, 255, 0), 1)
    return envelope(body + trailing)


def test_compat_is_native_only_and_reports_both_affected_messages():
    decoded = decode_fit(compat_fit(developer_clock='native'))
    assert decoded.parser == compat_parser()
    assert decoded.compatibility['strict_failure_code'] == 'invalid_standard_field_size'
    assert decoded.compatibility['affected_message_count'] == 2
    assert decoded.compatibility['malformed_declarations'] == [
        dict(local_message=10, global_message=21, field=3, declared_base_type=6,
             declared_size=1, base_type_size=4, sdk_effective_base_type=2,
             affected_messages=2),
    ]
    first, *_, last = [m.values for m in decoded.messages if m.name == 'event']
    assert first == dict(timestamp=datetime(2025, 1, 1, tzinfo=UTC), event='timer',
                         event_type='start', event_group=0)
    assert last['event_type'] == 'stop_all'
    assert (last['timestamp'] - first['timestamp']).total_seconds() == 28
    records = [m for m in decoded.messages if m.name == 'record']
    assert records[0].values['distance'] == 8
    assert records[0].units['heart_rate'] == 'bpm'
    assert records[-1].values == {'timestamp': datetime(2025, 1, 1, 0, 0, 26, tzinfo=UTC)}


def test_valid_fit_never_uses_sdk(monkeypatch):
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK used on strict FIT'))
    decoded = decode_fit(workout_fit(developer_clock='native'))
    assert decoded.parser == strict_parser()
    assert decoded.compatibility is None


@pytest.mark.parametrize('data,code', [
    (compat_fit()[:-1], 'invalid_fit_extent'),
    (compat_fit() + b'junk', 'invalid_fit_extent'),
    (compat_fit()[:-2] + bytes([compat_fit()[-2] ^ 1, compat_fit()[-1]]),
     'invalid_fit_footer_crc'),
    (compat_fit(global_number=65000), 'unknown_fit_global_message'),
    (compat_fit(field=200), 'unsupported_fit_standard_field'),
    (compat_fit(field=2), 'unsupported_fit_standard_field_size'),
    (compat_fit(trailing=b'\x0a\x00'), 'truncated_fit_record'),
    (compat_fit(developer_clock='compressed'), 'unsupported_compressed_timestamp'),
])
def test_fallback_fails_closed(data, code, monkeypatch):
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK used on invalid FIT'))
    with pytest.raises(FitDecodeError, match=code):
        decode_fit(data)


def test_compat_rejects_bad_header_crc_even_with_valid_footer():
    data = bytearray(compat_fit())
    data[12] ^= 1
    data[-2:] = struct.pack('<H', _fit_crc(data[:-2]))
    with pytest.raises(FitDecodeError):
        decode_fit(bytes(data))


@pytest.mark.parametrize('mode,code', [
    ('missing', 'fit_sdk_incomplete_decode'),
    ('different', 'fit_sdk_event_sibling_mismatch'),
])
def test_sdk_callbacks_must_match_complete_scan(monkeypatch, mode, code):
    original = Decoder.read

    def altered_read(self, **options):
        if mode == 'missing':
            return {}, []
        listener = options['mesg_listener']

        def altered_listener(number, message):
            if number == 21:
                message = {**message, 'event_type': 'stop_all'}
            listener(number, message)

        return original(self, **{**options, 'mesg_listener': altered_listener})

    monkeypatch.setattr(Decoder, 'read', altered_read)
    with pytest.raises(FitDecodeError, match=code):
        decode_fit(compat_fit())


def test_sdk_errors_discard_even_complete_output(monkeypatch):
    original = Decoder.read

    def read_with_error(*args, **kwargs):
        messages, errors = original(*args, **kwargs)
        assert messages and not errors
        return messages, [ValueError('private sample')]

    monkeypatch.setattr(Decoder, 'read', read_with_error)
    with pytest.raises(FitDecodeError, match='^fit_sdk_decode_failed$'):
        decode_fit(compat_fit())


def test_local_review_labels_compatibility_and_retains_original(tmp_path, capsys):
    source = tmp_path / 'synthetic.fit'
    data = compat_fit()
    source.write_bytes(data)
    digest, stored, parser = import_fit(source, tmp_path / 'raw', with_parser=True)
    assert parser == compat_parser()
    assert data == stored.read_bytes()
    review = review_fit(stored, digest)
    assert review.metrics['record_count'] == 7
    assert review.provenance['timer_state'] != 'assumed_active'
    assert 'fit_compatibility_fields_excluded' in review.limitations
    _print_fit_review(review)
    visible = capsys.readouterr().out
    assert 'Validated compatibility; affected messages: 2' in visible
    assert 'garmin-fit-sdk==21.223.0' in visible
    assert '1104624000' not in visible


def test_compatibility_does_not_change_fingerprint_for_unchanged_native_evidence():
    strict, strict_id = decode_fit_evidence(workout_fit(), frame_limit=250_000)
    compat, compat_id = decode_fit_evidence(compat_fit(), frame_limit=250_000)
    assert strict_id == strict_parser() and compat_id == compat_parser()
    assert strict['matching'] == compat['matching']
    assert strict['fingerprint'] == compat['fingerprint']
    assert 'fit_compatibility_fields_excluded' in compat['limitations']
    assert compat['provenance']['compatibility']['affected_message_count'] == 2


@pytest.mark.parametrize('mode', ['manual', 'queue', 'recover'])
def test_acquisition_and_recovery_record_real_parser(tmp_path, monkeypatch, mode):
    commands, calls, _ = delivery_fixture.__wrapped__(tmp_path)
    data = compat_fit()

    def invoke(operation):
        calls.append(operation)
        return embedded_fit(data)

    commands.invoke = invoke
    if mode == 'manual':
        assert fetch_selected_fit(commands)['status'] == 'downloaded'
    elif mode == 'queue':
        with commands.store.connection() as db:
            db.execute('''INSERT INTO coros_fit_jobs
                       (source_id, label_id, sport_type, state, discovered_at, due_at, updated_at)
                       VALUES (1, ?, ?, 'pending', 0, 0, 0)''',
                       (PAIR['labelId'], PAIR['sportType']))
        assert sync_coros(commands)['fit_acquisition']['downloaded'] == 1
    else:
        interrupt(monkeypatch, commands, 'after_promotion')
        assert counts(commands.store) == (1, 0, 0, 0, 0)
        assert recover_fit_intents(commands.store).outcomes == (FitRecoveryOutcome(1, 'recovered'),)
    assert len(calls) == 1
    assert counts(commands.store) == (1, 1, 1, 1, 1)
    assert fit_path(commands, data).read_bytes() == data
    with commands.store.connection() as db:
        for table in ('live_fit_intents', 'original_files', 'live_fit_acquisitions'):
            actual = db.execute(f'SELECT parser_version FROM {table}').fetchone()[0]
            assert actual == compat_parser()


@pytest.mark.parametrize('compatible', [False, True])
def test_build_evidence_from_verified_fit_acquisition(tmp_path, capsys, compatible):
    commands, _, _ = delivery_fixture.__wrapped__(tmp_path)
    data = compat_fit() if compatible else workout_fit()
    commands.invoke = lambda _: embedded_fit(data)
    assert fetch_selected_fit(commands)['status'] == 'downloaded'
    store = commands.store
    with store.connection() as db:
        acquisition_id, source_id, acquisition_parser = db.execute(
            'SELECT id, source_record_id, parser_version FROM live_fit_acquisitions',
        ).fetchone()
    parser = compat_parser() if compatible else strict_parser()
    assert acquisition_parser == parser
    with pytest.raises(EvidenceError, match='unavailable for this source'):
        build_evidence(store, source_id + 1, coros_fit_acquisition_id=acquisition_id)

    result = build_evidence(store, source_id, coros_fit_acquisition_id=acquisition_id)
    assert result == build_evidence(store, source_id, coros_fit_acquisition_id=acquisition_id)
    assert (result.source_id, result.parser_version) == (source_id, parser)
    with store.connection() as db:
        bound_id, context, evidence = db.execute(
            '''SELECT coros_fit_acquisition_id, context_json, evidence_json
               FROM normalized_evidence_versions WHERE id=?''', (result.id,),
        ).fetchone()
    assert bound_id == acquisition_id
    assert json.loads(context) == {'acquisition_parser': parser}
    stored = json.loads(evidence)
    strict, _ = decode_fit_evidence(workout_fit(), frame_limit=250_000)
    assert stored['matching'] == strict['matching']
    assert result.fingerprint == strict['fingerprint']
    if compatible:
        provenance = stored['provenance']['compatibility']
        assert provenance['strict_failure_code'] == 'invalid_standard_field_size'
        assert provenance['affected_message_count'] == 2
        assert 'event.timer_trigger' in provenance['excluded_fields']
        assert set(provenance['warnings']) <= set(result.limitations)
    else:
        assert stored['provenance'] == strict['provenance']
        assert result.limitations == tuple(strict['limitations'])

    assert main(['--data-dir', str(tmp_path), 'evidence', 'buildlocal', str(source_id),
                 '--coros-fit-acquisition', str(acquisition_id)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert set(output) == {'id', 'source_id', 'rules_version', 'parser_version', 'limitations'}
    assert output['parser_version'] == parser
    assert output['limitations'] == list(result.limitations)
