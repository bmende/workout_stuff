"""Read frozen canonical values alongside explicitly linked local evidence."""

import json
from datetime import UTC, datetime

from .acquisition_storage import EVIDENCE_SCHEMA_VERSION, _sha256, normalize_evidence
from .activity_detailed_review import detailed_source
from .coros_maintenance_schema import has_current_fit
from .match_decisions import _canonical, _class
from .match_service import (
    NORMALIZATION_RULES,
    MatchError,
    _detail,
    _id,
    _object,
    _selected_normalized,
    _selected_summary,
    _summary_data,
    _timestamp,
)

# Only known timing caveats are relevant to these summary observations. Do not
# emit arbitrary diagnostics or present sample coverage as part of this review.
_TIMING_LIMITATIONS = {
    'fit_compatibility_native_fields_only', 'fit_timer_duration_conflict',
    'fit_timer_unobserved', 'strava_moving_time_conflict', 'no_observed_active_time',
}


def _iso(timestamp):
    if timestamp is not None:
        try:
            return datetime.fromtimestamp(timestamp, UTC).isoformat()
        except (ValueError, OverflowError, OSError):
            pass
    return None


def _observations(data):
    duration = data['timer_or_moving_s']
    kind = data['state_kind']
    return dict(sport=data['sport'], sport_class=_class(data),
                started_at_utc=_iso(data['start']), distance_m=data['distance_m'],
                ended_at_utc=_iso(data['end']), elapsed_seconds=data['elapsed_s'],
                moving_seconds=duration if kind == 'moving' else None,
                timer_seconds=duration if kind == 'timer' else None,
                projected_timer_seconds=duration if kind is None else None)


def _projected_summary(row):
    payload = row['payload']
    version = row['evidence_schema_version']
    if version != EVIDENCE_SCHEMA_VERSION or not isinstance(payload, str):
        return None
    try:
        if _sha256(f'matching-evidence-v{version}:{payload}') == row['matching_fingerprint']:
            return normalize_evidence(json.loads(payload))
    except (ValueError, TypeError, OverflowError, RecursionError):
        pass
    return None


def _source_review(db, source):
    row = db.execute('SELECT provider FROM source_records WHERE id=?', (source,)).fetchone()
    provider = row[0] if row is not None else None
    result = dict(source_id=source, provider=None, status='unavailable', selected_input=None,
                  evidence=None, observations=None, limitations=[])
    limitations = result['limitations']
    if provider not in ('strava', 'coros'):
        limitations.append('missing_source_record' if row is None else 'unsupported_provider')
        return result

    result['provider'] = provider
    ref, reason, normalized = _selected_normalized(db, source, provider)
    input_key = 'strava_snapshot_id' if provider == 'strava' else 'coros_fit_acquisition_id'
    if _id(ref):
        result['selected_input'] = {input_key: ref}
    if reason is not None:
        limitations.append(reason)
    elif not _id(ref):
        limitations.append('invalid_selected_input')
    elif normalized is None:
        limitations.append('no_normalized_evidence')
    elif normalized['rules_version'] != NORMALIZATION_RULES:
        limitations.append('normalized_rules_version_unsupported')
    elif detail := _detail(normalized, provider):
        codes = _object(normalized['payload']).get('limitations')
        if isinstance(codes, list):
            limitations.extend(sorted({code for code in codes if isinstance(code, str)
                                       and code in _TIMING_LIMITATIONS}))
        result.update(status='normalized', observations=_observations(detail.data), evidence=dict(
            normalized_id=detail.normalized, matching_fingerprint=detail.fingerprint,
        ))
        return result
    else:
        limitations.append('normalized_evidence_unusable')
    if normalized is not None:
        result['selected_input']['unusable_normalized_id'] = normalized['id']

    summary = _selected_summary(db, source)
    if summary is None:
        limitations.append('no_projected_summary')
    else:
        result['evidence'] = dict(summary_acquisition_id=summary['id'],
                                  summary_component=summary['component'], matching_fingerprint=None)
        metadata = _projected_summary(summary)
        if metadata is None:
            limitations.append('projected_summary_unusable')
        else:
            result['evidence']['matching_fingerprint'] = summary['matching_fingerprint']
            result['observations'] = _observations(_summary_data(metadata, provider))
            if any(value not in (None, 'unknown') for value in result['observations'].values()):
                result['status'] = 'projected_summary'
            else:
                limitations.append('no_projected_measurements')
            if result['observations']['projected_timer_seconds'] is not None:
                limitations.append('projected_timer_semantics_unverified')
            if summary['component'] == 'legacy_summary':
                limitations.append('legacy_summary_not_current')
    return result


def _canonical_conflicts(canonical, sources):
    conflicts = []
    for source in sources:
        observations = source['observations']
        if observations is None:
            continue
        for field, frozen in canonical['values'].items():
            observed = observations[field]
            comparable_frozen = frozen
            if field == 'sport_class' and (
                frozen in ('running', 'cycling') or observed == 'unknown'
            ):
                # Compare the shared sport family when one side lacks a subtype.
                observed = observations['sport']
                if frozen == 'run':
                    comparable_frozen = 'running'
                elif frozen in ('outdoor_ride', 'virtual_ride', 'ebike_ride'):
                    comparable_frozen = 'cycling'
            if frozen in (None, 'unknown') or observed in (None, 'unknown'):
                continue
            if field == 'started_at_utc':
                equal = _timestamp(frozen) == _timestamp(observed)
            else:
                equal = comparable_frozen == observed
            if not equal:
                conflicts.append(dict(field=field, source_id=source['source_id'],
                                      canonical_value=frozen, source_value=observed,
                                      canonical_provenance=canonical['provenance'][field]))
    return conflicts


def _complementary_conflicts(sources):
    conflicts = []
    for field in ('ended_at_utc', 'elapsed_seconds', 'moving_seconds', 'timer_seconds'):
        observed = [dict(source_id=s['source_id'], value=s['observations'][field]) for s in sources
                    if s['observations'] is not None and s['observations'][field] is not None]
        if len({item['value'] for item in observed}) > 1:
            conflicts.append(dict(field=field, observations=observed))
    return conflicts


def review_activity(store, activity_id):
    """Read one active canonical and current evidence in a single local snapshot."""
    if not _id(activity_id):
        raise MatchError('Expected a positive local activity ID')
    with store.read_connection() as db:
        if not has_current_fit(db):
            raise MatchError('Review requires a migrated local store; run coaching init separately')
        canonical = _canonical(db, activity_id)
        if not canonical['active']:
            raise MatchError('Local canonical activity is inactive')
        if canonical['origin'] not in ('standalone', 'match'):
            raise MatchError('Invalid canonical origin')
        sources = [_source_review(db, source) for source in canonical['source_ids']]
        detailed_sources = [detailed_source(store, db, item['source_id'], item['provider'])
                            for item in sources]
    return dict(canonical=canonical, sources=sources,
                canonical_conflicts=_canonical_conflicts(canonical, sources),
                complementary_conflicts=_complementary_conflicts(sources),
                detailed_sources=detailed_sources)
