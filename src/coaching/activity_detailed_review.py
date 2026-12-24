"""Allowlisted detailed metrics from the exact current inputs of linked sources."""

from contextlib import ExitStack
from math import fsum
from pathlib import Path

from .fit import FitImportError, review_fit
from .fit_decode import COMPAT_LIMITATION, compat_parser, strict_parser
from .legacy_fit import _DIGEST
from .live_fit import LiveFitError, _directory, _namespace, _original_matches, _verified_fit
from .match_heads import enabled, head
from .normalized_evidence import MAX_POINTS, EvidenceError
from .strava_snapshots import _strava_inputs
from .streams import review_strava_streams

_FIT_FIELDS = ('heart_rate', 'power', 'cadence', 'speed')
_FIT_LIMITATIONS = {
    COMPAT_LIMITATION, 'fit_compatibility_native_fields_only', 'ambiguous_fit_timer_event',
    'unplaced_fit_timer_event', 'timestamp_gaps_or_nonmonotonic',
    'missing_or_invalid_record_timestamps', 'unknown_fit_timer_state_excluded',
}
_FIT_INTERVAL_COUNTS = (
    'gap_count', 'nonmonotonic_count', 'clock_recovery_pair_count',
    'missing_timestamp_pair_count', 'missing_timestamp_spans_without_duration',
)
_FIT_INTERVAL_SECONDS = (
    'observed_eligible_seconds', 'paused_seconds_within_short_intervals',
    'excluded_unknown_timer_seconds', 'excluded_gap_seconds', 'excluded_clock_reversal_seconds',
    'excluded_clock_recovery_pair_seconds', 'excluded_bounded_missing_timestamp_seconds',
)
_LAP_REASONS = {
    'missing_or_invalid_lap_start_time', 'invalid_lap_end_timestamp',
    'missing_end_and_no_valid_lap_elapsed_time', 'lap_end_not_after_start',
    'overlapping_lap_windows', 'no_active_time_in_eligible_record_intervals',
    'no_eligible_record_intervals_in_lap', 'no_valid_samples_in_active_intervals',
}
# Broad review plausibility limits, not wire limits or athlete-specific zones.
# Zero power and cadence are valid; invalid readings are not replaced with zero.
_STRAVA_FIELDS = {
    'heartrate': ('heart_rate', 'bpm', 25, 240),
    'watts': ('power', 'W', 0, 3000),
    'altitude': ('elevation', 'm', -12000, 100000),
    'cadence': ('cadence', 'rpm', 0, 220),
}
# Allow unusually long events, but omit implausible gain for a single activity.
_MAX_STRAVA_ELEVATION_GAIN_M = 100_000


def _pick(mapping, keys):
    return {key: mapping[key] for key in keys if key in mapping}


def _fit_intervals(intervals):
    if intervals is None:
        return None
    return {
        **_pick(intervals, _FIT_INTERVAL_SECONDS),
        'fields': {field: _pick(intervals['fields'][field], ('unit', 'valid_seconds',
                                                             'weighted_mean'))
                   for field in _FIT_FIELDS},
    }


def _fit_lap(lap):
    reason = lap['unavailable_reason']
    return dict(
        ordinal=lap['ordinal'],
        source_metrics={key: _pick(lap['source_metrics'][key], ('value', 'unit'))
                        for key in ('total_distance', 'total_timer_time', 'total_elapsed_time')},
        observed_intervals=_fit_intervals(lap['observed_intervals']),
        unavailable_reason=reason if reason in _LAP_REASONS else None,
    )


def _fit_detail(store, db, source, ref):
    row = db.execute(
        '''SELECT a.sha256, a.parser_version, f.source, f.relative_path, f.bytes
           FROM live_fit_current h
           JOIN live_fit_source_file_relations r
               ON (r.source_record_id,r.sha256)=(h.source_id,h.sha256)
           JOIN live_fit_acquisitions a ON (a.id,a.source_record_id,a.sha256)=
               (r.acquisition_id,r.source_record_id,r.sha256)
           JOIN original_files f ON f.sha256=a.sha256
           WHERE h.source_id=? AND a.id=?''', (source, ref),
    ).fetchone()
    if row is None:
        raise EvidenceError('Missing verified FIT relation')
    digest, parser, origin, path, size = row
    if (not isinstance(digest, str) or not _DIGEST.fullmatch(digest)
            or type(size) is not int
            or not _original_matches((origin, path, size), f'{digest}.fit', size)
            or parser not in (strict_parser(), compat_parser())):
        raise EvidenceError('Invalid retained FIT identity')
    with _namespace(store, store.path.parent) as namespace, ExitStack() as files:
        raw = _directory(namespace.data_fd, 'raw', files)
        # Use the existing bounded digest verifier, then review through the pinned
        # descriptor, never through the stored path. Recheck after the decoder runs.
        pin = _verified_fit(raw, row, files)[1]
        review = review_fit(Path('/proc/self/fd') / str(pin.fd), str(source))
        pin.check()
    expected = ('fitdecode ' + parser.removeprefix('strict-fit-v1/fitdecode==')
                if parser == strict_parser() else parser)
    if review.provenance['parser'] != expected:
        raise EvidenceError('FIT acquisition parser mismatch')
    return dict(
        parser=parser,
        metrics={'observed_intervals': _fit_intervals(review.metrics['observed_intervals'])},
        coverage={
            **_pick(review.metrics, ('record_count', 'lap_count')),
            'timestamp_count': review.coverage['timestamp_count'],
            'record_fields': {
                key: _pick(review.coverage['fields'][key], ('valid', 'missing', 'invalid'))
                for key in ('timestamp', *_FIT_FIELDS, 'enhanced_speed')
                if key in review.coverage['fields']
            },
            'intervals': _pick(review.coverage['intervals'], _FIT_INTERVAL_COUNTS),
        },
        laps=[_fit_lap(lap) for lap in review.metrics['lap_summaries']],
        method=_pick(review.provenance, ('interval_policy', 'max_interval_seconds', 'timer_state',
                                         'speed_source', 'power_source')),
        limitations=sorted(_FIT_LIMITATIONS.intersection(review.limitations)),
    )


def _stream_metadata(entry, key, unit):
    if not isinstance(entry, dict):
        return False
    values = entry.get('data')
    return (
        isinstance(values, list) and 0 < len(values) <= MAX_POINTS
        and entry.get('type', key) == key and entry.get('units', unit) == unit
        and entry.get('series_type') in ('time', 'distance')
        and ('resolution' not in entry or entry['resolution'] in ('low', 'medium', 'high'))
        and type(entry.get('original_size')) is int and entry['original_size'] >= len(values)
    )


def _sample(value, low, high):
    return value if type(value) in (int, float) and low <= value <= high else None


def _strava_metrics(streams, elapsed, source):
    time = streams.get('time')
    has_time = _stream_metadata(time, 'time', 's')
    times = time['data'] if has_time else []
    valid_time = (type(elapsed) is int and 0 < elapsed < 2**63 and len(times) >= 2
                  and all(type(t) is int and 0 <= t <= elapsed for t in times)
                  and all(a < b for a, b in zip(times, times[1:], strict=False)))
    bounded_streams = []
    if has_time:
        bounded_streams.append(dict(type='time', series_type=time['series_type'],
                                    data=[t if type(t) is int and 0 <= t < 2**63 else None
                                          for t in times]))
    metrics, state = {}, {}
    for key, (field, unit, low, high) in _STRAVA_FIELDS.items():
        entry = streams.get(key)
        if key not in streams:
            state[field] = 'missing_stream'
            continue
        if not _stream_metadata(entry, key, unit):
            state[field] = 'invalid_stream_metadata'
            continue
        values = [_sample(value, low, high) for value in entry['data']]
        bounded_streams.append(dict(type=key, series_type=entry['series_type'], data=values))
        if not valid_time:
            state[field] = 'invalid_time_stream'
            continue
        if (len(values) != len(times) or entry['original_size'] != len(values)
                or time['original_size'] != len(times)
                or entry['series_type'] != time['series_type']
                or entry.get('resolution') != time.get('resolution')):
            state[field] = 'unaligned_or_downsampled_stream'
            continue
        samples = [value for value in values if value is not None]
        if not samples:
            state[field] = 'no_valid_samples'
            continue
        state[field] = 'available'
        metrics[field] = dict(unit=unit, sample_min=min(samples), sample_max=max(samples),
                              sample_mean=fsum(samples) / len(samples))

    review = review_strava_streams(bounded_streams, str(source))
    counts = review.coverage['fields']
    coverage = dict(
        time={**_pick(counts.get('time', {}), ('total', 'valid', 'invalid')),
              'status': ('available' if valid_time else 'invalid_time_stream'
                         if 'time' in streams else 'missing_stream'),
              'observed_span_seconds': review.metrics['elapsed_s'] if valid_time else None,
              'sampling_basis': time['series_type'] if valid_time else None,
              'resolution': time.get('resolution') if valid_time else None},
        fields={field: {**_pick(counts.get(key, {}), ('total', 'valid', 'invalid')),
                        'status': state[field]}
                for key, (field, _, _, _) in _STRAVA_FIELDS.items()},
    )
    return metrics, coverage


def _strava_detail(db, source, ref):
    fetch_ids = db.execute(
        '''SELECT summary_fetch_id, detail_fetch_id, streams_fetch_id FROM match_strava_head
           WHERE source_id=? AND id=?''', (source, ref),
    ).fetchone()
    if fetch_ids is None:
        raise EvidenceError('Missing current Strava snapshot')
    payloads, refs, _, elapsed = _strava_inputs(db, source, fetch_ids)
    metrics, coverage = _strava_metrics(payloads['streams'], elapsed, source)
    detail = payloads['detail']
    gain = _sample(detail.get('total_elevation_gain'), 0, _MAX_STRAVA_ELEVATION_GAIN_M)
    if gain is not None:
        metrics['provider_reported_elevation_gain'] = dict(unit='m', value=gain)
    device_watts = detail.get('device_watts')
    return dict(
        parser='strava-keyed-json-v1',
        fetches={role: _pick(refs[role], ('fetch_id', 'acquisition_id', 'stream_bound_fetch_id'))
                 for role in ('summary', 'detail', 'streams')},
        metrics=metrics, coverage=coverage, laps=[],
        method=dict(stream_statistics='unweighted_valid_aligned_samples',
                    power_source=('device_reported' if device_watts is True else
                                  'estimated' if device_watts is False else 'unknown')),
        limitations=['strava_sample_alignment_is_heuristic', 'strava_samples_not_time_weighted',
                     'strava_laps_not_reviewed'],
    )


def detailed_source(store, db, source, provider):
    result = dict(source_id=source, provider=provider, status='unavailable', input=None,
                  limitations=[])
    if provider not in ('strava', 'coros'):
        result['limitations'] = ['unsupported_or_missing_source']
        return result
    ref, reason = head(db, source, provider, schema12=enabled(db))
    if type(ref) is int and 0 < ref < 2**63:
        result['input'] = {'strava_snapshot_id' if provider == 'strava'
                           else 'coros_fit_acquisition_id': ref}
    if reason is not None or result['input'] is None:
        result['limitations'] = [reason or 'invalid_current_input']
        return result
    try:
        detail = (_strava_detail(db, source, ref) if provider == 'strava'
                  else _fit_detail(store, db, source, ref))
    except (EvidenceError, FitImportError, LiveFitError, UnicodeError, RecursionError,
            OverflowError):
        result['limitations'] = ['current_fit_unavailable' if provider == 'coros'
                                 else 'current_strava_snapshot_unavailable']
        return result
    return {**result, 'status': 'reviewed', **detail}
