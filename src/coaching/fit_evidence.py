"""Map the shared FIT decoder's native fields into matching evidence."""

from .fit_decode import FitDecodeError, NativeMessage, decode_fit
from .normalized_evidence import MAX_POINTS, EvidenceError, normalize_fit

# fitdecode supplies UTC datetimes; timestamp fields have no units in this representation.
_FIELDS = {
    'session': {'start_time': None, 'timestamp': None, 'total_elapsed_time': 's',
                'total_timer_time': 's', 'total_distance': 'm', 'sport': None, 'sub_sport': None},
    'record': {'timestamp': None, 'distance': 'm', 'heart_rate': 'bpm'},
    'event': {'timestamp': None, 'event': None, 'event_type': None, 'event_group': None},
}


def decode_fit_evidence(data, *, frame_limit, expected_parser=None):
    try:
        parsed = decode_fit(data, reject_compressed=True, frame_limit=frame_limit,
                            expected_parser=expected_parser)
    except FitDecodeError as exc:
        code = str(exc)
        message = {
            'unsupported_compressed_timestamp': 'Unsupported compressed FIT evidence timestamp',
            'fit_frame_budget': 'FIT evidence frame budget exceeded',
        }.get(code, f'FIT evidence could not be decoded ({code})')
        raise EvidenceError(message) from None

    messages = {name: [] for name in _FIELDS}
    for frame in parsed.messages:
        expected = _FIELDS.get(frame.name)
        if expected is None:
            continue
        records = messages[frame.name]
        if len(records) >= MAX_POINTS:
            raise EvidenceError('FIT evidence record budget exceeded')
        if isinstance(frame, NativeMessage):
            values = {name: frame.values[name] for name, units in expected.items()
                      if name in frame.values and frame.units[name] == units}
        else:
            values = {field.name: field.value for field in frame.fields
                      if field.name in expected and field.field_def is not None
                      and not field.field_def.is_dev and field.units == expected[field.name]}
        records.append(values)
    evidence = normalize_fit(messages['session'], messages['record'], messages['event'])
    if parsed.compatibility is not None:
        # Parser provenance is diagnostic, not matching content. Actual value differences
        # have already been included in the semantic fingerprint by normalize_fit().
        evidence['limitations'] = sorted(set(evidence['limitations'])
                                         | set(parsed.compatibility['warnings']))
        evidence['provenance']['compatibility'] = parsed.compatibility
    return evidence, parsed.parser
