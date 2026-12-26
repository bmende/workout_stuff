"""A bounded weekly review of saved training, from one read-only snapshot."""

from datetime import UTC, date, datetime, timedelta
from math import isfinite

from .match_service import MatchError, _id
from .selected_evidence import SelectedEvidence, _stamp

SPORTS = ('run', 'outdoor_ride', 'virtual_ride', 'ebike_ride', 'unknown')
DURATIONS = ('elapsed_seconds', 'moving_seconds', 'timer_seconds')
METRICS = ('distance_m', *DURATIONS)
MAX_ROWS = 50_000
MAX_UNLINKED = 512
PAGE = 512


def calendar(week, timezone, *, now=None):
    today = (now or datetime.now(UTC)).astimezone(timezone).date()
    current = today - timedelta(days=today.weekday())
    try:
        selected = date.fromisoformat(week) if week is not None else current - timedelta(days=7)
        if week is not None and week != selected.isoformat():
            raise ValueError
        if selected.weekday() or selected > current:
            raise ValueError
        previous = selected - timedelta(days=7)
        following = selected + timedelta(days=7)
        def midnight(day):
            return datetime(day.year, day.month, day.day, tzinfo=timezone).astimezone(UTC)

        return ((previous, midnight(previous)), (selected, midnight(selected)), midnight(following),
                selected == current)
    except (ValueError, OverflowError, TypeError):
        raise MatchError('Choose a Monday as YYYY-MM-DD; future weeks are not available.') from None


def _sport(value):
    return value if value in SPORTS else 'unknown'


def _metric(value):
    return value if type(value) in (int, float) and isfinite(value) and 0 <= value <= 1e15 else None


def _pages(db, query, label):
    cursor = -(2**63)
    examined = 0
    while True:
        rows = db.execute(query, (cursor, min(PAGE, MAX_ROWS - examined + 1))).fetchall()
        if not rows:
            return
        examined += len(rows)
        if examined > MAX_ROWS:
            raise MatchError(f'Weekly review {label} inventory exceeds its local scan limit; '
                             'no totals were produced. Use individual activity review instead.')
        yield from rows
        cursor = rows[-1][0]


def _bucket(start, weeks):
    return next((week for week in weeks if week['start'] <= start < week['end']), None)


def _new_week(day, start, end, partial):
    return dict(week=day.isoformat(), start=start, end=end, partial=partial,
                workouts=[], unlinked=[])


def _duration_fields(projection, start, end):
    fields = dict.fromkeys(DURATIONS)
    evidence = None
    if projection is None:
        reason = 'no_confirmed_primary'
    elif projection.review is None:
        reason = (projection.limitations[0] if projection.limitations else 'no_usable_observation')
    else:
        evidence = dict(source_id=projection.source_id, provider=projection.provider,
                        kind='normalized' if projection.normalized_id else 'summary',
                        id=projection.normalized_id or projection.summary_acquisition_id)
        if projection.start is None:
            reason = 'current_observation_start_unusable'
        elif not start.timestamp() <= projection.start < end.timestamp():
            reason = 'current_observation_in_other_week'
        else:
            fields.update({key: _metric(projection.review[key]) for key in DURATIONS})
            reason = None if any(value is not None for value in fields.values()) else (
                'duration_fields_unavailable')
    return dict(**fields, duration_evidence=evidence, duration_reason=reason)


def _inventory(db, selected, weeks):
    unplaced = dict(canonical=0, unlinked=0)
    for activity, raw_start, sport, distance, primary in _pages(db, '''
        SELECT a.id, CASE WHEN length(a.started_at_utc)<=64 THEN a.started_at_utc END,
               a.sport_class, a.distance_m, l.source_record_id
        FROM activities a LEFT JOIN canonical_lifecycle c ON c.activity_id=a.id
        LEFT JOIN source_links l ON l.source_record_id=c.primary_source_id AND l.activity_id=a.id
        WHERE a.id>? AND c.active IS NOT 0 ORDER BY a.id LIMIT ?
    ''', 'canonical'):
        start = _stamp(raw_start)
        if start is None:
            unplaced['canonical'] += 1
            continue
        week = _bucket(start, weeks)
        if week is not None:
            projection = selected.project(primary) if _id(primary) else None
            week['workouts'].append(dict(activity_id=activity, start_utc=start.isoformat(),
                                         sport=_sport(sport), distance_m=_metric(distance),
                                         **_duration_fields(projection, week['start'],
                                                            week['end'])))
    for source, provider, linked in _pages(db, '''
        SELECT s.id,s.provider,l.activity_id FROM source_records s
        LEFT JOIN source_links l ON l.source_record_id=s.id
        WHERE s.id>? ORDER BY s.id LIMIT ?
    ''', 'source'):
        if linked is not None or provider not in ('strava', 'coros'):
            continue
        projection = selected.project(source) if _id(source) else None
        if projection is None or projection.start is None:
            unplaced['unlinked'] += 1
            continue
        start = datetime.fromtimestamp(projection.start, UTC)
        week = _bucket(start, weeks)
        if week is None:
            continue
        observation = projection.review or {}
        week['unlinked'].append(dict(source_id=source, provider=provider,
                                     start_utc=start.isoformat(),
                                     sport=_sport(observation.get('sport_class')),
                                     distance_m=_metric(observation.get('distance_m')),
                                     **_duration_fields(projection, week['start'], week['end'])))
    return unplaced


def _metric_totals(rows):
    out = {'workouts': len(rows)}
    for key in METRICS:
        values = [row[key] for row in rows if row[key] is not None]
        out[key] = dict(known_sum=sum(values) if values else (None if rows else 0),
                        contributing=len(values), missing=len(rows) - len(values))
    return out


def _subtotal(rows):
    return dict(total=_metric_totals(rows),
                by_sport={sport: _metric_totals([row for row in rows if row['sport'] == sport])
                          for sport in SPORTS})


def _summarize(week, unplaced, capped):
    week['workouts'].sort(key=lambda row: (row['start_utc'], row['activity_id']))
    week['unlinked'].sort(key=lambda row: (row['start_utc'], row['source_id']))
    counts = dict.fromkeys(('counted', 'possible_match', 'search_unavailable'), 0)
    by_sport = {sport: counts.copy() for sport in SPORTS}
    accepted = []
    for row in week['unlinked']:
        counts[row['status']] += 1
        by_sport[row['sport']][row['status']] += 1
        if row['status'] == 'counted':
            accepted.append(row)
    reasons = []
    if unplaced:
        reasons.append('unplaced_unlinked_in_library')
    if capped:
        reasons.append('dated_unlinked_budget')
    if counts['possible_match']:
        reasons.append('possible_matches')
    if counts['search_unavailable']:
        reasons.append('search_unavailable')
    week['canonical'] = _subtotal(week['workouts'])
    week['single_provider'] = _subtotal(accepted)
    week['combined_counted'] = _subtotal(week['workouts'] + accepted)
    for key in ('single_provider', 'combined_counted'):
        week[key].update(complete=not reasons, incomplete_reasons=reasons)
        if reasons and not accepted and key == 'single_provider':
            # Known contribution count is distinct from a complete zero subtotal.
            week[key]['total']['workouts'] = None
    week['unlinked_counts'] = dict(total=counts, by_sport=by_sport)
    week['start_utc'] = week.pop('start').isoformat()
    week['end_utc'] = week.pop('end').isoformat()


def _delta(now, last):
    output = {}
    for key in ('workouts', *METRICS):
        if key == 'workouts':
            output[key] = dict(value=now[key] - last[key], reason=None)
        elif now[key]['missing'] or last[key]['missing']:
            output[key] = dict(value=None, reason='canonical_coverage_incomplete')
        else:
            output[key] = dict(value=now[key]['known_sum'] - last[key]['known_sum'], reason=None)
    return output


def review_week(store, timezone, *, week=None, now=None):
    from .weekly_candidates import CandidateSearch

    (prior, start_prior), (day, start), end, partial = calendar(week, timezone, now=now)
    previous = _new_week(prior, start_prior, start, False)
    current = _new_week(day, start, end, partial)
    weeks = (previous, current)
    try:
        with store.read_connection() as db:
            has_schema = db.execute("SELECT 1 FROM sqlite_master WHERE name='schema_migrations'")
            if not has_schema.fetchone() or not db.execute(
                'SELECT 1 FROM schema_migrations WHERE version=16'
            ).fetchone():
                raise MatchError('Run coaching init to migrate the local store.')
            selected = SelectedEvidence(db)
            unplaced = _inventory(db, selected, weeks)
            capped = sum(len(item['unlinked']) for item in weeks) > MAX_UNLINKED
            search = CandidateSearch(db, selected)
            # Give the selected week's count first use of the bounded pair assessments.
            # Classification still holds every known hit even if no assessment slots remain.
            scope = {row['source_id'] for row in current['unlinked']}
            count, match_reason = search.confirmable_count(scope, capped=capped)
            for item in weeks:
                for row in item['unlinked']:
                    if capped:
                        row.update(status='search_unavailable', reason='dated_unlinked_budget')
                    else:
                        row.update(search.classify(row['source_id'], row['provider'],
                                                   _stamp(row['start_utc']).timestamp()))
    except FileNotFoundError:
        raise MatchError('Run coaching init to create the local store.') from None
    for item in weeks:
        _summarize(item, unplaced['unlinked'], capped)
    comparison = dict(scope='canonical_only', kind='partial_vs_full' if partial else 'full_vs_full',
                      deltas=None, reason='current_week_partial' if partial else None)
    if not partial:
        a, b = current['canonical'], previous['canonical']
        comparison['deltas'] = dict(total=_delta(a['total'], b['total']), by_sport={
            sport: _delta(a['by_sport'][sport], b['by_sport'][sport]) for sport in SPORTS})
    # Neighbor-week aggregates and completeness are in this report; rows can be requested directly.
    previous.pop('workouts')
    previous.pop('unlinked')
    return dict(scope='saved_library_only', timezone=str(timezone), current=current,
                previous=previous, comparison=comparison, unplaced=unplaced,
                confirmable_pairs=dict(count=count, reason=match_reason))
