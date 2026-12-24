"""Strict FIT decoding and a narrowly validated Garmin SDK compatibility path."""

import io
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version

import fitdecode
from fitdecode.exceptions import FitParseError
from fitdecode.utils import compute_crc

MAX_FIT_BYTES = 50_000_000
MAX_FIT_FRAMES = 250_000
SDK_VERSION = '21.223.0'
# Weighted upper bounds for retained objects, field slots and temporary array elements.
MAX_SDK_ALLOCATION_UNITS = 1_000_000
MAX_SDK_DEVELOPER_COMPARISONS = 1_000_000
_ABSOLUTE_CLOCK_MIN = 0x10000000
STRICT_FAILURE = 'invalid_standard_field_size'
COMPAT_LIMITATION = 'fit_compatibility_fields_excluded'
_BAD_SIZE = re.compile(
    r'FIT parsing error @ \d+: invalid field size 1 in definition message @ \d+'
    r' for type uint32 \(expected a multiple of 4\)'
)
# FIT wire types include the endian flag. Garmin's definition callback reports only the low ID.
_BASE_SIZES = dict(zip(
    (0x00, 0x01, 0x02, 0x83, 0x84, 0x85, 0x86, 0x07, 0x88, 0x89, 0x0A,
     0x8B, 0x8C, 0x0D, 0x8E, 0x8F, 0x90),
    (1, 1, 1, 2, 2, 4, 4, 1, 4, 8, 1, 2, 4, 1, 8, 8, 8), strict=True,
))
# Only declared native fields used by review or evidence, in FIT profile units.
_NATIVE = {
    18: ('session', dict(start_time=None, timestamp='s', total_elapsed_time='s',
                         total_timer_time='s', total_distance='m', sport=None, sub_sport=None)),
    19: ('lap', dict(start_time=None, timestamp='s', total_elapsed_time='s',
                     total_timer_time='s', total_distance='m')),
    20: ('record', dict(timestamp='s', distance='m', heart_rate='bpm', speed='m/s',
                        enhanced_speed='m/s', cadence='rpm', power='watts')),
    21: ('event', dict(timestamp='s', event=None, event_type=None, event_group=None)),
}
_FIT_EPOCH = datetime(1989, 12, 31, tzinfo=UTC)


class FitDecodeError(ValueError):
    """A fixed, safe-to-display error code (no raw FIT values)."""


@dataclass(frozen=True)
class NativeMessage:
    name: str
    values: dict
    units: dict


@dataclass(frozen=True)
class DecodedFit:
    parser: str
    messages: tuple
    compatibility: dict | None = None


def strict_parser():
    return f'strict-fit-v1/fitdecode=={fitdecode.__version__}'


def compat_parser():
    return f'compat-fit-v1/garmin-fit-sdk=={SDK_VERSION}/{strict_parser()}'


def _extent(data):
    if not 14 <= len(data) <= MAX_FIT_BYTES:
        raise FitDecodeError('fit_byte_budget_or_truncation')
    header_size = data[0]
    if header_size not in (12, 14) or data[8:12] != b'.FIT':
        raise FitDecodeError('invalid_fit_header')
    end = header_size + int.from_bytes(data[4:8], 'little')
    if end + 2 != len(data):
        raise FitDecodeError('invalid_fit_extent')
    return header_size, end


def _check_chain_extent(data):
    if not 14 <= len(data) <= MAX_FIT_BYTES:
        raise FitDecodeError('fit_byte_budget_or_truncation')
    offset = 0
    files = 0
    while offset < len(data):
        files += 1
        if files > MAX_FIT_FRAMES // 2:
            raise FitDecodeError('fit_frame_budget')
        header_size = data[offset]
        if header_size not in (12, 14) or data[offset + 8:offset + 12] != b'.FIT':
            raise FitDecodeError('invalid_fit_extent')
        offset += header_size + int.from_bytes(data[offset + 4:offset + 8], 'little') + 2
    if offset != len(data):
        raise FitDecodeError('invalid_fit_extent')


def decode_fit(data, *, collect=True, reject_compressed=False, expected_parser=None,
               allow_strict_chains=False, frame_limit=MAX_FIT_FRAMES):
    """Consume FIT in full. Replay binds both policy and installed parser versions."""
    frame_limit = min(frame_limit, MAX_FIT_FRAMES)
    if allow_strict_chains:
        _check_chain_extent(data)
    else:
        _extent(data)
    if expected_parser not in (None, strict_parser(), compat_parser()):
        raise FitDecodeError('parser_version_mismatch')
    frames = []
    try:
        with fitdecode.FitReader(
            io.BytesIO(data), check_crc=fitdecode.CrcCheck.RAISE,
            error_handling=fitdecode.ErrorHandling.RAISE,
        ) as reader:
            for count, frame in enumerate(reader, 1):
                if count > frame_limit:
                    raise FitDecodeError('fit_frame_budget')
                if isinstance(frame, fitdecode.records.FitDataMessage):
                    if reject_compressed and frame.time_offset is not None:
                        raise FitDecodeError('unsupported_compressed_timestamp')
                    if collect:
                        frames.append(frame)
    except FitDecodeError:
        raise
    except FitParseError as exc:
        if not _BAD_SIZE.fullmatch(str(exc)):
            raise FitDecodeError('strict_fit_decode_failed') from None
        if expected_parser == strict_parser():
            raise FitDecodeError('parser_version_mismatch') from None
        # Retain only the offset; never expose third-party error strings or partial messages.
        failure_offset = exc.offset
    except Exception:
        raise FitDecodeError('strict_fit_decode_failed') from None
    else:
        if expected_parser == compat_parser():
            raise FitDecodeError('parser_version_mismatch')
        return DecodedFit(strict_parser(), tuple(frames))
    header_size, end = _extent(data)
    return _decode_compat(data, header_size, end, failure_offset, collect, frame_limit)


@dataclass
class _Definition:
    local: int
    global_number: int
    architecture: int
    fields: tuple
    developer: tuple
    malformed: bool
    native_fields: tuple
    data_allocation_units: int
    affected: int = 0

    def sdk_signature(self):
        return (
            self.local, self.global_number, self.architecture,
            tuple((number, size, 2 if self.malformed and number == 3 else base & 31)
                  for number, size, base in self.fields),
            self.developer,
        )


@dataclass(frozen=True)
class _Message:
    definition: _Definition
    native_raw: tuple


def _scan(data, start, end, failure_offset, profile, frame_limit):
    """Walk the wire format without relying on Garmin's message/definition parser."""
    if start == 14 and int.from_bytes(data[12:14], 'little') not in (
        0, compute_crc(data, end=12),
    ):
        raise FitDecodeError('invalid_fit_header_crc')
    if compute_crc(data, end=end) != int.from_bytes(data[end:end + 2], 'little'):
        raise FitDecodeError('invalid_fit_footer_crc')

    position = start
    local_defs = {}
    events = []
    malformed = []
    matched_offset = False
    developer_ids = set()
    developer_profiles = {}
    descriptions_per_index = {}
    allocation_units = 0
    developer_comparisons = 0

    def charge(allocation, comparisons=0):
        nonlocal allocation_units, developer_comparisons
        allocation_units += allocation
        developer_comparisons += comparisons
        if allocation_units > MAX_SDK_ALLOCATION_UNITS:
            raise FitDecodeError('fit_sdk_allocation_budget')
        if developer_comparisons > MAX_SDK_DEVELOPER_COMPARISONS:
            raise FitDecodeError('fit_sdk_developer_lookup_budget')

    def take(size):
        nonlocal position
        next_position = position + size
        if next_position > end:
            raise FitDecodeError('truncated_fit_record')
        value = data[position:next_position]
        position = next_position
        return value

    while position < end:
        if len(events) >= frame_limit - 2:
            raise FitDecodeError('fit_frame_budget')
        definition_offset = position
        header = take(1)[0]
        if header & 0x80:
            raise FitDecodeError('unsupported_compressed_timestamp')
        if header & 0x10 or header & 0x60 == 0x20:
            raise FitDecodeError('invalid_fit_record_header')
        local = header & 15
        if header & 0x40:
            reserved, architecture, n0, n1, count = take(5)
            if reserved or architecture not in (0, 1) or not count:
                raise FitDecodeError('unsupported_fit_definition')
            endian = 'little' if architecture == 0 else 'big'
            global_number = int.from_bytes(bytes((n0, n1)), endian)
            if global_number not in profile:
                raise FitDecodeError('unknown_fit_global_message')
            fields = []
            seen = set()
            bad = False
            for _ in range(count):
                number, size, base = take(3)
                if (number in seen or not size or base not in _BASE_SIZES
                        or number not in profile[global_number]['fields']):
                    raise FitDecodeError('unsupported_fit_standard_field')
                fields.append((number, size, base))
                seen.add(number)
                if size % _BASE_SIZES[base]:
                    if (global_number, number, size, base) != (21, 3, 1, 0x86):
                        raise FitDecodeError('unsupported_fit_standard_field_size')
                    bad = True
                    matched_offset |= definition_offset == failure_offset
            native_fields = _native_definition(global_number, fields, profile[global_number])
            developer = []
            developer_units = 0
            if header & 0x20:
                seen_dev = set()
                for _ in range(take(1)[0]):
                    number, size, index = take(3)
                    key = (index, number)
                    description = developer_profiles.get(key)
                    if key in seen_dev or description is None or not size:
                        raise FitDecodeError('unsupported_fit_developer_field')
                    base_size = _BASE_SIZES[description[0]]
                    if size % base_size:
                        raise FitDecodeError('unsupported_fit_developer_field')
                    developer.append((number, size, index))
                    developer_units += size // base_size
                    seen_dev.add(key)
            field_count = len(fields) + len(developer)
            # Definitions retain dictionaries/format metadata; each decoded record also
            # uses a message object, per-field slots, unpacked values and array copies.
            charge(16 + 10 * field_count)
            elements = developer_units + sum(max(1, size // _BASE_SIZES[base])
                                             for _, size, base in fields)
            definition = _Definition(local, global_number, architecture, tuple(fields),
                                     tuple(developer), bad, native_fields,
                                     12 + 8 * field_count + 3 * elements)
            local_defs[local] = definition
            events.append(definition)
            if bad:
                malformed.append(definition)
            continue

        definition = local_defs.get(local)
        if definition is None:
            raise FitDecodeError('undefined_fit_local_message')
        charge(definition.data_allocation_units,
               sum(descriptions_per_index[index] for _, _, index in definition.developer))
        raw_fields = {number: (base, take(size)) for number, size, base in definition.fields}
        take(sum(size for _, size, _ in definition.developer))
        if definition.global_number in (206, 207):
            index = _developer_metadata(definition, raw_fields, developer_ids, developer_profiles)
            if index is not None:
                # Garmin appends even identical descriptions; charge the full list length
                # for each lookup, including repeats preceding a later distinct field.
                descriptions_per_index[index] = descriptions_per_index.get(index, 0) + 1
        endian = 'big' if definition.architecture else 'little'
        native_raw = tuple(int.from_bytes(raw_fields[number][1], endian)
                           for number, _, _, _ in definition.native_fields)
        if definition.malformed:
            definition.affected += 1
            if not {0, 1, 253} <= raw_fields.keys():
                raise FitDecodeError('unverified_fit_event_sibling')
        events.append(_Message(definition, native_raw))

    if not matched_offset or not malformed or any(not item.affected for item in malformed):
        raise FitDecodeError('unconfirmed_fit_compatibility_scope')
    return events, malformed


def _developer_metadata(definition, fields, ids, descriptions):
    def uint8(number):
        base, raw = fields.get(number, (None, b''))
        if base != 2 or len(raw) != 1 or raw[0] == 255:
            raise FitDecodeError('invalid_fit_developer_metadata')
        return raw[0]

    if definition.global_number == 207:
        index = uint8(3)
        if index in ids:
            raise FitDecodeError('ambiguous_fit_developer_id')
        ids.add(index)
        return None

    index, number, base = (uint8(field) for field in (0, 1, 2))
    name_base, name = fields.get(3, (None, b''))
    if (index not in ids or base not in _BASE_SIZES or name_base != 7
            or not name.rstrip(b'\0') or not name.endswith(b'\0')):
        raise FitDecodeError('invalid_fit_developer_metadata')

    # Compare every declared field and wire type. Normalize numeric endianness
    # per element, but keep strings byte-exact (the SDK drops invalid UTF-8).
    signature = {}
    for field, (wire_type, raw) in fields.items():
        size = _BASE_SIZES[wire_type]
        if definition.architecture and size > 1:
            raw = b''.join(raw[i:i + size][::-1] for i in range(0, len(raw), size))
        signature[field] = (wire_type, raw)
    key = (index, number)
    description = (base, signature)
    if descriptions.setdefault(key, description) != description:
        raise FitDecodeError('invalid_fit_developer_metadata')
    return index


def _native_definition(global_number, fields, profile):
    if global_number not in _NATIVE:
        return ()
    _, expected_units = _NATIVE[global_number]
    strict_fields = fitdecode.profile.MESSAGE_TYPES[global_number].fields
    native_fields = []
    for number, size, base in fields:
        field = profile['fields'][number]
        name = field['name']
        if name not in expected_units:
            continue
        strict_field = strict_fields.get(number)
        unit = field['units']
        if isinstance(unit, list) and len(unit) == 1:
            unit = unit[0]
        unit = unit or None
        if (unit != expected_units[name] or size != _BASE_SIZES[base]
                or fitdecode.types.BASE_TYPES[base].name != field['base_type']
                or base not in (0, 2, 0x84, 0x86) or strict_field is None
                or strict_field.name != name or strict_field.type.name != field['type']
                or field['scale'] != [strict_field.scale or 1]
                or field['offset'] != [strict_field.offset or 0]):
            raise FitDecodeError('unsupported_fit_native_field_encoding')
        native_fields.append((number, strict_field, unit, (1 << (size * 8)) - 1))
    return tuple(native_fields)


def _decode_compat(data, start, end, failure_offset, collect, frame_limit):
    try:
        if version('garmin-fit-sdk') != SDK_VERSION:
            raise FitDecodeError('unsupported_garmin_fit_sdk_version')
        from garmin_fit_sdk import Decoder, Profile, Stream
    except (ImportError, PackageNotFoundError):
        raise FitDecodeError('garmin_fit_sdk_unavailable') from None

    profile = Profile['messages']
    events, malformed = _scan(data, start, end, failure_offset, profile, frame_limit)
    expected = iter(events)
    result = []

    def definition_listener(value):
        reference = next(expected, None)
        signature = (
            value['local_mesg_num'], value['global_mesg_num'], value['architecture'],
            tuple((f['field_id'], f['size'], f['base_type']) for f in value['field_definitions']),
            tuple((f['field_definition_number'], f['size'], f['developer_data_index'])
                  for f in value['developer_field_defs']),
        )
        if not isinstance(reference, _Definition) or reference.sdk_signature() != signature:
            raise FitDecodeError('fit_sdk_definition_mismatch')

    def message_listener(global_number, value):
        item = next(expected, None)
        if not isinstance(item, _Message) or item.definition.global_number != global_number:
            raise FitDecodeError('fit_sdk_message_mismatch')
        if global_number in _NATIVE:
            native = _native_message(item, value)
            if collect:
                result.append(native)

    try:
        _, errors = Decoder(Stream.from_bytes_io(io.BytesIO(data))).read(
            enable_crc_check=True, expand_sub_fields=False, expand_components=False,
            apply_scale_and_offset=False, convert_datetimes_to_dates=False,
            convert_types_to_strings=False,
            merge_heart_rates=False, mesg_definition_listener=definition_listener,
            mesg_listener=message_listener,
        )
    except Exception:
        raise FitDecodeError('fit_sdk_decode_failed') from None
    if errors:
        first = errors[0]
        raise FitDecodeError(str(first) if isinstance(first, FitDecodeError)
                             else 'fit_sdk_decode_failed') from None
    if next(expected, None) is not None:
        raise FitDecodeError('fit_sdk_incomplete_decode')
    return DecodedFit(compat_parser(), tuple(result), {
        'strict_failure_code': STRICT_FAILURE,
        'warnings': [COMPAT_LIMITATION, 'fit_compatibility_native_fields_only'],
        'excluded_fields': ['event.data', 'event.timer_trigger', 'event.data_subfields'],
        'malformed_declarations': [
            {'local_message': definition.local, 'global_message': 21, 'field': 3,
             'declared_base_type': 6, 'declared_size': 1, 'base_type_size': 4,
             'sdk_effective_base_type': 2, 'affected_messages': definition.affected}
            for definition in malformed
        ],
        'affected_message_count': sum(definition.affected for definition in malformed),
    })


def _native_message(item, message):
    definition = item.definition
    name, expected_units = _NATIVE[definition.global_number]
    values, units = {}, {}
    error = ('fit_sdk_event_sibling_mismatch' if definition.malformed
             else 'fit_sdk_native_field_mismatch')
    # The SDK confirms raw values only. The wire determines field presence, clocks and units.
    fields_and_values = zip(definition.native_fields, item.native_raw, strict=True)
    for (_, field, unit, invalid), raw in fields_and_values:
        key = field.name
        sdk_value = message.get(key)
        if raw == invalid:
            if sdk_value is not None:
                raise FitDecodeError(error)
            value = None
        else:
            if type(sdk_value) is not int or sdk_value != raw:
                raise FitDecodeError(error)
            value = raw
            if field.type.name == 'date_time':
                if raw >= _ABSOLUTE_CLOCK_MIN:
                    value = _FIT_EPOCH + timedelta(seconds=raw)
                    unit = None
            elif field.type.enum:
                value = field.type.enum.get(raw, raw)
            elif field.scale or field.offset:
                value = raw / (field.scale or 1) - (field.offset or 0)
        values[key] = value
        units[key] = unit
    if any(key in message and key not in values for key in expected_units):
        raise FitDecodeError(error)
    return NativeMessage(name, values, units)
