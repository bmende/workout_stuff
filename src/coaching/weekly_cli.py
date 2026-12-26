"""Read-only weekly report entry point."""

import json
import sys
from sqlite3 import Error as SQLiteError

from .config import Settings
from .match_service import MatchError
from .review_text import _table
from .storage import Store
from .weekly_review import METRICS, review_week

SPORT_LABELS = {'run': 'Run', 'outdoor_ride': 'Outdoor ride', 'virtual_ride': 'Virtual ride',
                'ebike_ride': 'E-bike ride', 'unknown': 'Unknown sport'}


def add_arguments(sub):
    parser = sub.add_parser('review-week', help='review a week of saved training without writes')
    parser.add_argument('--week', metavar='YYYY-MM-DD', help='Monday; default last completed week')
    parser.add_argument('--json', action='store_true', help='emit structured SI values')


def _units(key, value):
    if value is None:
        return 'unavailable'
    if key == 'distance_m':
        return f'{value / 1000:,.2f} km'
    if key in METRICS:
        return f'{value / 60:,.1f} min'
    return str(value)


def _render_buckets(subtotal):
    rows = []
    for sport, item in [('Total', subtotal['total']), *subtotal['by_sport'].items()]:
        values = [SPORT_LABELS.get(sport, sport), _units('workouts', item['workouts'])]
        for metric in METRICS:
            entry = item[metric]
            values.append(f"{_units(metric, entry['known_sum'])} "
                          f"({entry['contributing']} known, {entry['missing']} missing)")
        rows.append(values)
    return _table(('Sport', 'Workouts', 'Distance', 'Elapsed', 'Moving', 'Timer'), rows)


def text_report(report, timezone):
    from datetime import datetime

    def local(start):
        return datetime.fromisoformat(start).astimezone(timezone).strftime('%a %Y-%m-%d %H:%M %Z')

    lines = [f"Weekly training review ({report['timezone']}; saved library only)",
             'Canonical start, sport and distance are frozen; '
             'durations use current primary evidence.']
    weeks = [('Selected week', report['current']), ('Previous week', report['previous'])]
    for title, week in weeks:
        state = 'partial' if week['partial'] else 'completed calendar week'
        lines.extend(['', f"{title}: Monday {week['week']} ({state})", 'Canonical subtotal',
                      *_render_buckets(week['canonical'])])
        for key, name in [('single_provider', 'Single-provider subtotal'),
                          ('combined_counted', 'Combined counted training')]:
            item = week[key]
            detail = ('complete for the saved library' if item['complete'] else
                      'incomplete: ' + ', '.join(item['incomplete_reasons']).replace('_', ' '))
            lines.extend([f'{name} — {detail}', *_render_buckets(item)])
        lines.append('Unlinked records (counted / possible match / search unavailable):')
        for sport, counts in week['unlinked_counts']['by_sport'].items():
            lines.append(f"  {SPORT_LABELS[sport]}: {counts['counted']} / "
                         f"{counts['possible_match']} / {counts['search_unavailable']}")
    lines.extend(['', 'Selected-week workouts (use coaching review-activity ACTIVITY_ID):'])
    for row in report['current']['workouts']:
        durations = ', '.join(f"{key.split('_')[0]} {_units(key, row[key])}" for key in METRICS[1:])
        note = f"; {row['duration_reason'].replace('_', ' ')}" if row['duration_reason'] else ''
        lines.append(f"  {row['activity_id']}: {local(row['start_utc'])}; "
                     f"{SPORT_LABELS[row['sport']]}; {_units('distance_m', row['distance_m'])}; "
                     f'{durations}{note}')
    lines.append('Selected-week unlinked sources (not canonical review IDs):')
    for row in report['current']['unlinked']:
        reason = row['reason'].replace('_', ' ')
        lines.append(f"  {row['provider']} source {row['source_id']}: {local(row['start_utc'])}; "
                     f"{SPORT_LABELS[row['sport']]}; {row['status'].replace('_', ' ')} — {reason}")
    comparison = report['comparison']
    lines.extend(['', 'Canonical-only change (not change in total recorded training):'])
    if comparison['deltas'] is None:
        lines.append('  unavailable: partial vs full week')
    else:
        groups = comparison['deltas']
        for sport, changes in [('Total', groups['total']), *groups['by_sport'].items()]:
            labels = []
            for key, value in changes.items():
                detail = _units(key, value['value'])
                if value['reason']:
                    detail += ' (incomplete canonical coverage)'
                labels.append(f"{key.split('_')[0]} {detail}")
            lines.append(f"  {SPORT_LABELS.get(sport, sport)}: {', '.join(labels)}")
    count = report['confirmable_pairs']
    match_detail = (str(count['count']) if count['count'] is not None else
                    'unavailable: ' + count['reason'].replace('_', ' '))
    lines.extend([f'Currently confirmable pairs touching selected-week sources: {match_detail}',
                  f"Library records without a reliable week: {report['unplaced']['canonical']} "
                  f"canonical, {report['unplaced']['unlinked']} unlinked.",
                  'A counterpart absent from this library may arrive in a later sync.'])
    return '\n'.join(lines)


def run(args):
    try:
        settings = Settings.from_environment(load_provider_credentials=False)
        store = Store(args.data_dir.expanduser() / settings.database_path.name
                      if args.data_dir else settings.database_path)
        report = review_week(store, settings.timezone, week=args.week)
        print(json.dumps(report, allow_nan=False, ensure_ascii=True) if args.json else
              text_report(report, settings.timezone))
        return 0
    except MatchError as exc:
        print(f'Weekly review failed: {exc}', file=sys.stderr)
    except (SQLiteError, OSError, ValueError, TypeError):
        print('Weekly review failed: local store unavailable or malformed.', file=sys.stderr)
    return 1
