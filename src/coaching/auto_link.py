"""Conservative, local-only automatic matching orchestration."""

import time
from collections import Counter
from sqlite3 import Error as SQLiteError

from . import match_service as matching
from .live_fit import LiveFitError, _migrated_namespace
from .locks import ProcessLocked
from .match_freshness import is_current, source_work
from .match_work import MAX_SOURCES, _run

POLICY_VERSION = 'auto-link-v1'
MAX_LINKS = 10
MAX_ADMISSIONS = 80
ADMISSION_SECONDS = 6
INVENTORY_LIMIT = 50_000
PAIR_LIMIT = 512
GUIDANCE = ('Inspect coaching matches work. Use coaching matches reconcile or drain for explicit '
            'local matching maintenance; repeat --enable to resume bounded offline work.')
AUTHORIZATION = ('Enable authorizes offline linking now and on subsequent qualifying syncs, '
                 'including an already configured scheduled caller. '
                 'No caller is started or changed.')


def _settings(db):
    return db.execute('SELECT * FROM auto_link_settings WHERE singleton=1').fetchone()


def readiness(db, *, deadline=None):
    """Check the entire bounded supported inventory in this transaction's snapshot."""
    generation, rules = db.execute('SELECT generation,rules_version FROM match_pool').fetchone()
    counts = Counter()
    last = 0
    examined = 0
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            counts['time_budget'] = 1
            break
        rows = db.execute('''SELECT s.id,s.provider,w.state,w.generation,w.evidence_state,
                                    w.reason,w.recheck,w.pair_through
                             FROM source_records s LEFT JOIN match_work w ON w.source_id=s.id
                             WHERE s.id>? ORDER BY s.id LIMIT ?''',
                          (last, min(512, INVENTORY_LIMIT + 1 - examined))).fetchall()
        if not rows:
            break
        examined += len(rows)
        if examined > INVENTORY_LIMIT:
            counts['inventory_cap'] = 1
            break
        last = rows[-1][0]
        for _, provider, state, revision, evidence, reason, recheck, through in rows:
            if provider not in ('strava', 'coros'):
                continue
            if state is None:
                counts['untracked_inventory'] += 1
            elif state == 'exhausted':
                counts['exhausted_work'] += 1
            elif reason == 'processing_error':
                counts['failed_work'] += 1
            elif state != 'complete' or evidence == 'pending' or recheck or through is not None:
                counts['pending_work'] += 1
            else:
                if reason == 'candidate_cap':
                    counts['candidate_cap'] += 1
                elif reason is not None:
                    counts['unknown_work'] += 1
                if revision != generation:
                    counts['dirty_generation'] += 1
    if rules != matching.RULES_VERSION:
        counts.setdefault('dirty_generation', 1)
    return generation, dict(counts)


def evaluate(db, assessment_id, *, require_enabled=False, context=None, deadline=None):
    """Evaluate one actively published pair; no state from selection is trusted on apply."""
    from .match_decisions import _assessment, _current, _pair, _quality, auto_veto
    from .match_rules import trace_corroboration
    from .selected_evidence import SelectedEvidence

    if require_enabled and not _settings(db)['enabled']:
        return None, 'disabled'
    generation, blocked = readiness(db, deadline=deadline) if context is None else context[0]
    if blocked:
        return None, next(iter(blocked))
    row = _assessment(db, assessment_id)
    pair = _pair(row)
    ordered = sorted(pair)
    publication = db.execute('''SELECT assessment_id,generation,active FROM match_current_pairs
                                WHERE pair_low=? AND pair_high=?''', ordered).fetchone()
    if publication is None or tuple(publication) != (assessment_id, generation, 1):
        return None, 'stale_publication'
    veto = auto_veto(db, pair)
    if veto:
        return None, veto
    records = [matching._source(db, source) for source in pair]
    if any(record is None or record[0] not in ('strava', 'coros') for record in records):
        return None, 'unusable_source'
    if records[0][0] == records[1][0]:
        return None, 'same_provider'
    if any(record[1] is not None for record in records):
        return None, 'already_associated'
    saved = matching._object(row['result_json'])
    hold = _policy_hold(saved)
    if hold:
        return None, hold
    selected = SelectedEvidence(db, admission_open=lambda: (
        deadline is None or time.monotonic() < deadline)) if context is None else context[1]
    hold = _competition(selected, pair, records)
    if hold:
        return None, hold
    links, inputs, fresh, _ = _current(db, row)
    work = [source_work(db, source) for source in pair]
    if not fresh or not is_current(row, generation, (generation, False), links, inputs, work,
                                   row['result_json']):
        return None, 'stale_evidence'
    current = matching.compare(inputs[0].data, inputs[1].data, links)
    if (current['eligibility'] != 'eligible' or current['contradictions']
            or current['confidence'] != 'high' or not current['plausible']):
        return None, 'current_evidence_not_high'
    corroboration = trace_corroboration(inputs[0].data, inputs[1].data)
    if not corroboration['corroborated']:
        return None, 'no_positive_trace_corroboration'
    primary = max(range(2), key=lambda index: _quality(inputs[index], pair[index]))
    return dict(assessment_id=assessment_id, source_ids=ordered, primary_source_id=pair[primary],
                policy_version=POLICY_VERSION, corroboration=corroboration), None


def _policy_hold(result):
    if result.get('contradictions') != [] or result.get('eligibility') != 'eligible':
        return 'ineligible_or_conflicting'
    if (result.get('ambiguity') != 'none_detected' or result.get('plausible_count') != 1
            or result.get('candidate_cap_reached') is not False
            or result.get('unassessed_competitors') is not False):
        return 'incomplete_or_ambiguous_search'
    if result.get('confidence') != 'high' or result.get('plausible') is not True:
        return 'not_high'
    return None


def _competition(selected, pair, records):
    for index, source in enumerate(pair):
        projection = selected.project(source)
        if projection.start is None:
            return 'unusable_pair_start'
        other = pair[1-index]
        candidates = selected.nearby(records[1-index][0], projection.start,
                                     matching.WINDOW_SECONDS, limit=2)
        if any(candidate != other for candidate in candidates.source_ids):
            return 'nearby_competitor'
        if not candidates.complete:
            return getattr(candidates, 'reason', None) or 'unplaceable_competitor'
        if other not in candidates.source_ids:
            return 'pair_outside_selected_window'
    return None


def _select(db, *, deadline=None):
    from .selected_evidence import SelectedEvidence

    state = readiness(db, deadline=deadline)
    generation, blocked = state
    report = dict(enabled=bool(_settings(db)['enabled']), policy_version=POLICY_VERSION,
                  generation=generation, readiness=blocked, would_link=[], held={},
                  inspected_pairs=0)
    if blocked:
        return {**report, 'stop': 'matching_not_ready', 'guidance': GUIDANCE}
    rows = db.execute('''SELECT assessment_id,active,generation FROM match_current_pairs
                         ORDER BY pair_low,pair_high LIMIT ?''', (PAIR_LIMIT + 1,)).fetchall()
    if len(rows) > PAIR_LIMIT:
        return {**report, 'stop': 'pair_projection_cap', 'guidance': GUIDANCE}
    selected = SelectedEvidence(db, admission_open=lambda: (
        deadline is None or time.monotonic() < deadline))
    held = Counter()
    for assessment, active, revision in rows:
        if deadline is not None and time.monotonic() >= deadline:
            report['stop'] = 'time_budget'
            break
        if not active:
            continue
        report['inspected_pairs'] += 1
        if revision != generation:
            held['stale_publication'] += 1
            continue
        proposal, reason = evaluate(db, assessment, context=(state, selected))
        if proposal:
            report['would_link'].append(proposal)
        else:
            held[reason] += 1
    report['held'] = dict(sorted(held.items()))
    return report


def inspect(store, *, dry_run=False):
    try:
        with store.read_connection() as db:
            schema = db.execute("SELECT 1 FROM sqlite_master WHERE name='auto_link_settings'")
            if schema.fetchone() is None:
                raise matching.MatchError('Run coaching init to migrate the local store.')
            if not dry_run:
                return dict(enabled=bool(_settings(db)['enabled']), policy_version=POLICY_VERSION)
            return {**_select(db), 'mode': 'snapshot_only'}
    except FileNotFoundError:
        raise matching.MatchError('Run coaching init to create the local store.') from None


def _reconcile(namespace, remaining, deadline):
    """Resume a stable-key inventory pass without resetting existing jobs or seed cursors."""
    with namespace.connection() as db:
        db.execute('BEGIN IMMEDIATE')
        settings = _settings(db)
        after = settings['reconcile_after']
        through = settings['reconcile_through']
        complete = settings['reconcile_complete_through']
        if through is None:
            _, blocked = readiness(db, deadline=deadline)
            for reason in ('time_budget', 'inventory_cap'):
                if reason in blocked:
                    return 0, reason
            if 'untracked_inventory' not in blocked:
                return 0, None
            through, = db.execute('SELECT coalesce(max(id),0) FROM source_records').fetchone()
            # A normally appended source already has a trigger-created job. Check for a
            # legacy hole before advancing past a previous pass's completion marker.
            hole = db.execute('''SELECT 1 FROM source_records s WHERE s.id<=?
                                 AND s.provider IN ('strava','coros') AND NOT EXISTS
                                 (SELECT 1 FROM match_work w WHERE w.source_id=s.id) LIMIT 1''',
                              (complete,)).fetchone()
            after = 0 if hole else complete
        admitted = 0
        while True:
            row = db.execute('''SELECT id,provider FROM source_records WHERE id>? AND id<=?
                                ORDER BY id LIMIT 1''', (after, through)).fetchone()
            if row is None:
                db.execute('''UPDATE auto_link_settings SET reconcile_after=0,
                              reconcile_complete_through=?,reconcile_through=NULL''', (through,))
                return admitted, None
            stop = ('time_budget' if time.monotonic() >= deadline else
                    'admission_budget' if admitted >= remaining else None)
            if stop:
                db.execute('UPDATE auto_link_settings SET reconcile_after=?,reconcile_through=?',
                           (after, through))
                return admitted, stop
            after, provider = row
            admitted += 1
            if provider in ('strava', 'coros'):
                db.execute('''INSERT INTO match_work(source_id,served)
                              VALUES (?,(SELECT coalesce(max(served),0)+1 FROM match_work))
                              ON CONFLICT(source_id) DO NOTHING''', (after,))


def _apply_phase(namespace, report, deadline, *, offline):
    from .match_decisions import apply_auto

    if offline:
        admitted, stop = _reconcile(namespace, MAX_ADMISSIONS, deadline)
        report['reconciled_rows'] = admitted
        if stop:
            report['stop'] = stop
            return
    refresh = offline
    while True:
        remaining = MAX_ADMISSIONS - report['reconciled_rows'] - report['matching_admissions']
        if time.monotonic() >= deadline:
            report['stop'] = 'time_budget'
            return
        if refresh:
            with namespace.connection() as db:
                _, blocked = readiness(db, deadline=deadline)
            hard_stops = set(blocked) - {'dirty_generation', 'pending_work'}
            if hard_stops:
                report.update(stop='matching_not_ready', readiness=blocked)
                return
            if blocked:
                if not remaining:
                    report.update(stop='admission_budget', readiness=blocked)
                    return
                batch = _run(namespace, min(remaining, MAX_SOURCES), False,
                             deadline=deadline, stop_on_failure=True)
                report['matching_admissions'] += batch['admitted']
                if batch.get('stop') not in (None, 'source_budget'):
                    report['stop'] = batch['stop']
                    return
                if batch['more']:
                    continue
        with namespace.connection() as db:
            db.execute('BEGIN')
            selected = _select(db, deadline=deadline)
        report.update({key: selected[key] for key in ('held', 'readiness', 'inspected_pairs')})
        if 'stop' in selected:
            report['stop'] = selected['stop']
            return
        candidates = selected['would_link']
        if not candidates:
            report['stop'] = 'no_qualifying_pairs'
            return
        if len(report['applied']) >= MAX_LINKS:
            report['stop'] = 'link_budget'
            report['remaining_qualifying'] = len(candidates)
            return
        receipt, reason = apply_auto(namespace, candidates[0]['assessment_id'], deadline=deadline)
        if reason:
            report['stop'] = reason
            return
        report['applied'].append(receipt)
        refresh = True


def text_report(report):
    status = {True: 'enabled', False: 'disabled', None: 'unavailable'}[report['enabled']]
    lines = [f"Automatic linking: {status} ({report['policy_version']})"]
    if report.get('mode') == 'snapshot_only':
        lines.append('Dry run: this snapshot does not enable linking or authorize future pairs.')
    if report.get('authorization'):
        lines.append(report['authorization'])
    if 'would_link' in report:
        lines.append(f"Would link: {len(report['would_link'])}")
        for pair in report['would_link']:
            left, right = pair['source_ids']
            channels = ', '.join(pair['corroboration']['channels'])
            lines.append(f"  Assessment {pair['assessment_id']}: sources {left} and {right}; "
                         f"primary {pair['primary_source_id']}; corroboration: {channels}")
    if 'applied' in report:
        lines.append(f"Applied: {len(report['applied'])}")
        for receipt in report['applied']:
            lines.append(f"  Decision {receipt['decision_id']}; activity {receipt['activity_id']}")
        lines.append(f"Local admissions: {report['reconciled_rows']} reconciliation, "
                     f"{report['matching_admissions']} matching.")
    for key in ('readiness', 'held'):
        if report.get(key):
            lines.append(f"{key.capitalize()}: " + ', '.join(
                f'{name}={count}' for name, count in report[key].items()))
    if report.get('stop'):
        lines.append(f"Stopped: {report['stop']}")
    if report.get('guidance'):
        lines.append(report['guidance'])
    return '\n'.join(lines)


def _report():
    return dict(enabled=None, policy_version=POLICY_VERSION, applied=[], reconciled_rows=0,
                matching_admissions=0)


def set_enabled(store, enabled):
    if enabled and (store.path.parent / 'offline-config.toml').is_file():
        raise matching.MatchError('Automatic linking cannot be enabled in an offline restore.')
    report = _report()
    deadline = time.monotonic() + ADMISSION_SECONDS
    if enabled:
        report['authorization'] = AUTHORIZATION
    try:
        with _migrated_namespace(store, migrate=enabled) as namespace:
            with namespace.connection() as db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('UPDATE auto_link_settings SET enabled=? WHERE singleton=1',
                           (int(enabled),))
            report['enabled'] = enabled
            if enabled:
                _apply_phase(namespace, report, deadline, offline=True)
            else:
                report['stop'] = 'disabled'
    except ProcessLocked:
        report['stop'] = 'locked'
    except (LiveFitError, OSError, SQLiteError):
        report['stop'] = 'storage_unavailable'
    if report['stop'] not in ('disabled', 'no_qualifying_pairs'):
        report['guidance'] = GUIDANCE
    return report


def after_sync(store, matching_report, acquisition):
    """Called only by completed sync workflows, never by manual drains or finally hooks."""
    report = _report()
    deadline = time.monotonic() + ADMISSION_SECONDS
    try:
        report['enabled'] = inspect(store)['enabled']
        if not report['enabled']:
            report['stop'] = 'disabled'
        elif not isinstance(acquisition, dict) or acquisition.get('qualified') is not True:
            report['stop'] = 'acquisition_not_qualified'
            if isinstance(acquisition, dict):
                report['acquisition_reason'] = acquisition.get('reason')
        elif (not isinstance(matching_report, dict) or matching_report.get('more') is not False
              or matching_report.get('errors') != 0 or matching_report.get('exhausted') != 0
              or matching_report.get('stop') is not None):
            report['stop'] = 'initial_matching_incomplete'
        else:
            with _migrated_namespace(store) as namespace:
                with namespace.connection() as db:
                    report['enabled'] = bool(_settings(db)['enabled'])
                if report['enabled']:
                    _apply_phase(namespace, report, deadline, offline=False)
                else:
                    report['stop'] = 'disabled'
    except ProcessLocked:
        report['stop'] = 'locked'
    except Exception:
        # A local automation failure must not replace acquisition accounting.
        report['stop'] = 'automatic_processing_unavailable'
    return report
