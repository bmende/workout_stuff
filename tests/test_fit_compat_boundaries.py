"""Synthetic FIT wire probes for compatibility/replay boundaries."""

import struct
from importlib.metadata import PackageNotFoundError

import pytest
from _evidence_support import definition, workout_fit
from garmin_fit_sdk import Decoder
from test_fit_compat import compat_fit, envelope

from coaching import fit_decode
from coaching.fit import FitImportError, import_fit, review_fit
from coaching.fit_decode import FitDecodeError, compat_parser, decode_fit, strict_parser
from coaching.fit_evidence import decode_fit_evidence
from coaching.normalized_evidence import EvidenceError

STAMP = 1104624000


def _record(local, form, *values):
    return bytes([local]) + struct.pack('<' + form, *values)


def _extra(data, local, global_number, fields, form, *values):
    return envelope(data[14:-2] + definition(local, global_number, fields)
                    + _record(local, form, *values))


def _native(data, name):
    return [message.values for message in decode_fit(data).messages if message.name == name]


@pytest.mark.parametrize('endian', ['<', '>'])
@pytest.mark.parametrize('raw,units', [(4, 's'), (0xffffffff, 's'), (0x10000000, None)])
def test_native_clock_values_and_units_match_strict(endian, raw, units):
    definitions_and_data = []
    for local, global_number in enumerate((18, 19, 20, 21), 11):
        fields = [(253, 4, 0x86)]
        clocks = [raw]
        if global_number in (18, 19):
            fields.append((2, 4, 0x86))
            clocks.append(raw)
        definitions_and_data.append(
            bytes([0x40 | local, 0, int(endian == '>')])
            + struct.pack(endian + 'HB', global_number, len(fields))
            + bytes(part for field in fields for part in field)
            + bytes([local]) + struct.pack(endian + 'I' * len(clocks), *clocks)
        )
    body = b''.join(definitions_and_data)
    strict = decode_fit(envelope(body))
    compatible = decode_fit(envelope(compat_fit()[14:-2] + body))
    assert strict.parser == strict_parser() and compatible.parser == compat_parser()
    for frame, native in zip(strict.messages, compatible.messages[-4:], strict=True):
        assert isinstance(native, fit_decode.NativeMessage) and frame.name == native.name
        for field in frame.fields:
            assert native.values[field.name] == field.value
            assert native.units[field.name] == field.units
        assert native.units['timestamp'] == units
        if frame.name in ('session', 'lap'):
            assert native.units['start_time'] is None


@pytest.mark.parametrize('kind', ['session_start', 'session_end', 'record', 'event'])
@pytest.mark.parametrize('value', [4, 0xffffffff])
def test_relative_and_invalid_evidence_clocks_match_strict(kind, value):
    if kind.startswith('session'):
        old = _record(2, 'IIIIIBB', STAMP, STAMP + 28, 28000, 14000, 5000, 2, 7)
        new = _record(2, 'IIIIIBB', value if kind == 'session_start' else STAMP,
                      value if kind == 'session_end' else STAMP + 28, 28000, 14000, 5000, 2, 7)
        expected = 'invalid_fit_session_bounds'
        message, index = 'session', 0
    elif kind == 'record':
        old = _record(0, 'IIB', STAMP + 4, 800, 104)
        new = _record(0, 'IIB', value, 800, 104)
        expected = 'invalid_fit_record_clock'
        message, index = 'record', 0
    else:
        old = _record(1, 'IBB', STAMP + 6, 0, 1)  # Unaffected by malformed local 10.
        new = _record(1, 'IBB', value, 0, 1)
        expected = 'unplaced_fit_timer_event'
        message, index = 'event', 1

    def replace(data):
        assert data[14:-2].count(old) == 1
        return envelope(data[14:-2].replace(old, new, 1))

    strict, _ = decode_fit_evidence(replace(workout_fit()), frame_limit=250_000)
    malformed = replace(compat_fit())
    compat, _ = decode_fit_evidence(malformed, frame_limit=250_000)
    key = 'start_time' if kind == 'session_start' else 'timestamp'
    assert _native(malformed, message)[index][key] == (None if value == 0xffffffff else value)
    assert expected in strict['limitations'] and expected in compat['limitations']
    assert compat['matching'] == strict['matching']
    assert compat['fingerprint'] == strict['fingerprint']


@pytest.mark.parametrize('value', [4, 0xffffffff, None])
def test_lap_declared_end_is_not_replaced_by_elapsed(tmp_path, value):
    fields = [(2, 4, 0x86), (7, 4, 0x86)]
    form, values = 'II', [STAMP, 4000]
    if value is not None:
        fields.append((253, 4, 0x86))
        form += 'I'
        values.append(value)
    strict, compat = (_extra(data, 7, 19, fields, form, *values)
                      for data in (workout_fit(), compat_fit()))
    native = _native(compat, 'lap')[0]
    if value == 0xffffffff:
        assert 'timestamp' in native and native['timestamp'] is None
    elif value is None:
        assert 'timestamp' not in native
    else:
        assert native['timestamp'] == value
    for index, data in enumerate((strict, compat)):
        path = tmp_path / f'lap-{index}.fit'
        path.write_bytes(data)
        lap = review_fit(path, 'synthetic').metrics['lap_summaries'][0]
        if value is not None:
            assert lap['unavailable_reason'] == 'invalid_lap_end_timestamp'
            assert lap['end_time'] is None and lap['end_source'] is None
        else:
            assert lap['end_source'] == 'start_time_plus_total_elapsed_time'


def test_all_invalid_native_array_rejected_before_sdk(monkeypatch):
    data = _extra(compat_fit(), 7, 20, [(3, 2, 2)], 'BB', 255, 255)
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK entered'))
    with pytest.raises(FitDecodeError, match='unsupported_fit_native_field_encoding'):
        decode_fit(data, collect=False)


def test_native_hr_callback_cannot_mutate_evidence(monkeypatch):
    original = Decoder.read

    def mutate(self, **options):
        listener = options['mesg_listener']

        def change(number, message):
            if number == 20 and 'heart_rate' in message:
                message = {**message, 'heart_rate': message['heart_rate'] + 1}
            listener(number, message)

        return original(self, **{**options, 'mesg_listener': change})

    monkeypatch.setattr(Decoder, 'read', mutate)
    with pytest.raises(EvidenceError, match='fit_sdk_native_field_mismatch'):
        decode_fit_evidence(compat_fit(), frame_limit=250_000)


def test_local_strict_chains_and_single_file_fallback(tmp_path):
    strict = workout_fit()
    source = tmp_path / 'strict-chain.fit'
    source.write_bytes(strict * 2)
    digest, stored, parser = import_fit(source, tmp_path / 'raw', with_parser=True)
    assert parser == strict_parser()
    assert review_fit(stored, digest).metrics['record_count'] == 14
    with pytest.raises(EvidenceError, match='invalid_fit_extent'):
        decode_fit_evidence(strict * 2, frame_limit=250_000)
    source.write_bytes(compat_fit() + strict)
    with pytest.raises(FitImportError, match='invalid_fit_extent'):
        import_fit(source, tmp_path / 'raw')
    with pytest.raises(FitImportError, match='invalid_fit_extent'):
        review_fit(source, 'synthetic')


@pytest.mark.parametrize('data,parser', [
    (compat_fit(), strict_parser()), (workout_fit(), compat_parser()),
    (workout_fit(), 'strict-fit-v1/fitdecode==0.0.0'),
])
def test_evidence_requires_recorded_parser(data, parser):
    with pytest.raises(EvidenceError, match='parser_version_mismatch'):
        decode_fit_evidence(data, frame_limit=250_000, expected_parser=parser)


def test_compat_replay_fails_closed_if_sdk_unavailable(monkeypatch):
    def unavailable(name):
        raise PackageNotFoundError(name)

    monkeypatch.setattr(fit_decode, 'version', unavailable)
    with pytest.raises(EvidenceError, match='garmin_fit_sdk_unavailable'):
        decode_fit_evidence(compat_fit(), frame_limit=250_000, expected_parser=compat_parser())
    assert decode_fit_evidence(workout_fit(), frame_limit=250_000,
                               expected_parser=strict_parser())[1] == strict_parser()


def test_work_budget_counts_arrays_and_record_slots_before_sdk(monkeypatch):
    # An ignored FIT HR message with a non-native array: it is not a review/metrics field,
    # but the SDK would still unpack and retain every element with expansions turned off.
    body = compat_fit()[14:-2]
    body += definition(7, 132, [(0, 240, 0x84)])
    payload = _record(7, '120H', *([5] * 120))
    below, boundary, over = (envelope(body + payload * n) for n in (1, 2, 3))
    # Base fixture: four definitions at 66+46+46+86, then data records at
    # 67*2 + 45*2 + 45*7 + one session at 89. Extra definition costs 26;
    # each array record costs 12 + 8 + 3*120, for a total of 1,658 at two.
    monkeypatch.setattr(fit_decode, 'MAX_SDK_ALLOCATION_UNITS', 1658)
    assert decode_fit(below, collect=False).parser == compat_parser()
    assert decode_fit(boundary, collect=False).parser == compat_parser()
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK entered'))
    with pytest.raises(FitDecodeError, match='fit_sdk_allocation_budget'):
        decode_fit(over, collect=False)


def _developer_description(*, index=0, number=2, endian='<', overrides=None):
    fields = {0: (2, bytes([index])), 1: (2, bytes([number])), 2: (2, b'\x02'),
              3: (7, b'caf\xc3\xa9\0'), 4: (2, b'\x01'), 6: (2, b'\x0a\x14'),
              8: (7, b'm\0'), 14: (0x84, struct.pack(endian + 'H', 20))}
    fields.update(overrides or {})
    fields = {number: field for number, field in fields.items() if field is not None}
    return (
        bytes([0x45, 0, int(endian == '>')])
        + struct.pack(endian + 'HB', 206, len(fields))
        + bytes(part for number, (base, raw) in fields.items() for part in (number, len(raw), base))
        + b'\x05' + b''.join(raw for _, raw in fields.values())
    )


def _developer_id(index):
    return definition(4, 207, [(3, 1, 2)]) + bytes([4, index])


def _developer_record_definition(index=0, number=2):
    return b'\x66' + definition(6, 20, [(253, 4, 0x86)])[1:] + bytes([1, number, 1, index])


@pytest.mark.parametrize('name', [b'caf\xc3\xa9\0', b'caf\xff\0'])
def test_exact_developer_descriptions_repeat_before_and_after_use(name):
    description = _developer_description(overrides={3: (7, name)})
    use = _record(6, 'IB', STAMP + 28, 6)
    prefix = compat_fit()[14:-2] + _developer_id(0) + description
    baseline = decode_fit(envelope(prefix + _developer_record_definition() + use * 2))
    repeated = decode_fit(envelope(prefix + description + _developer_record_definition()
                                   + use + description + use))
    assert repeated == baseline
    assert repeated.parser == compat_parser()


def test_equivalent_endianness_and_distinct_developer_keys():
    body = compat_fit()[14:-2] + _developer_id(0) + _developer_id(1)
    body += _developer_description() + _developer_description(endian='>')
    body += _developer_description(number=3) + _developer_description(index=1)
    for index, number in [(0, 2), (0, 3), (1, 2)]:
        body += _developer_record_definition(index, number) + _record(6, 'IB', STAMP + 28, 6)
    assert decode_fit(envelope(body), collect=False).parser == compat_parser()


@pytest.mark.parametrize('changes', [
    {3: (7, b'other\0')},
    {2: (2, b'\x01')},
    {8: (7, b's\0')},
    {4: (2, b'\x02')},
    {6: (2, b'\x0a\x15')},
    {8: None},
    {8: (7, b'm\0\0')},
    {8: (7, b'm\xff\0')},  # SDK ignores the invalid byte; the wire comparison must not.
    {14: (0x84, b'\x00\x14')},
], ids=['name', 'base', 'units', 'array', 'scale-array', 'missing-field', 'string-padding',
        'invalid-utf8', 'numeric-value'])
def test_conflicting_developer_description_is_rejected_before_sdk(monkeypatch, changes):
    body = compat_fit()[14:-2] + _developer_id(0) + _developer_description()
    body += _developer_record_definition() + _record(6, 'IB', STAMP + 28, 6)
    body += _developer_description(overrides=changes)
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK entered'))
    with pytest.raises(FitDecodeError, match='^invalid_fit_developer_metadata$'):
        decode_fit(envelope(body), collect=False)


def test_duplicate_developer_id_still_rejected():
    body = compat_fit()[14:-2] + _developer_id(0) + _developer_description() + _developer_id(0)
    with pytest.raises(FitDecodeError, match='^ambiguous_fit_developer_id$'):
        decode_fit(envelope(body), collect=False)


def test_work_budget_counts_duplicate_developer_descriptions(monkeypatch):
    body = compat_fit()[14:-2] + _developer_id(0)
    description = _developer_description()
    body += description + description + _developer_description(number=3)
    body += _developer_record_definition(number=3) + _record(6, 'IB', STAMP + 28, 6)
    data = envelope(body)
    # The later distinct field occupies the third entry in the SDK's actual list.
    monkeypatch.setattr(fit_decode, 'MAX_SDK_DEVELOPER_COMPARISONS', 3)
    assert decode_fit(data, collect=False).parser == compat_parser()
    monkeypatch.setattr(fit_decode, 'MAX_SDK_DEVELOPER_COMPARISONS', 2)
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK entered'))
    with pytest.raises(FitDecodeError, match='^fit_sdk_developer_lookup_budget$'):
        decode_fit(data, collect=False)


def test_work_budget_counts_all_developer_descriptions_for_index(monkeypatch):
    body = compat_fit()[14:-2]
    body += definition(4, 207, [(3, 1, 2)]) + bytes([4, 0])
    body += definition(5, 206, [(0, 1, 2), (1, 1, 2), (2, 1, 2), (3, 2, 7)])
    for number in range(3):
        body += bytes([5, 0, number, 2, 65 + number, 0])
    body += bytes([0x66]) + definition(6, 20, [(253, 4, 0x86)])[1:]
    body += bytes([1, 2, 1, 0])
    payload = _record(6, 'IB', STAMP + 28, 6)
    monkeypatch.setattr(fit_decode, 'MAX_SDK_DEVELOPER_COMPARISONS', 6)
    assert decode_fit(envelope(body + payload * 2), collect=False).parser == compat_parser()
    monkeypatch.setattr(Decoder, 'read', lambda *a, **kw: pytest.fail('SDK entered'))
    with pytest.raises(FitDecodeError, match='fit_sdk_developer_lookup_budget'):
        decode_fit(envelope(body + payload * 3), collect=False)
