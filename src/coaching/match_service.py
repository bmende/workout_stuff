"""Explicit local matching: bounded searches and immutable assessment history."""

import json
from dataclasses import dataclass
from hashlib import sha256

from .acquisition_storage import json_text
from .live_fit import _migrated_namespace
from .match_heads import enabled, head
from .match_rules import MAX_DURATION, MAX_POINTS, RULES_VERSION, WINDOW_SECONDS, compare
from .match_schema import NORMALIZED_START as _NORMALIZED
from .match_schema import SUMMARY_ROLE, SUMMARY_START
from .normalized_evidence import _STRAVA_SPORTS, _number, _utc
from .normalized_evidence import RULES_VERSION as NORMALIZATION_RULES
from .sqlite_ids import next_positive_rowid_sql

MAX_CANDIDATES = 16
MAX_INDEX_HITS = 32  # Per evidence index, before checking the selected version.
MAX_LIST = 100
MAX_EVIDENCE_BYTES = 4_000_000
_PROVIDERS = {"strava": "coros", "coros": "strava"}
_SPORTS = ("running", "cycling", "unknown")
_SUBTYPES = ("outdoor", "virtual", "indoor", "ebike", "unknown")


class MatchError(ValueError):
    """A local assessment could not be performed."""


@dataclass(frozen=True)
class Input:
    normalized: int | None
    summary: int | None
    fingerprint: str
    data: dict
    limitations: tuple[str, ...] = ()
    identity_input_digest: str | None = None
    identity_limitations: tuple[str, ...] = ()

    def refs(self):
        return self.normalized, self.summary, self.fingerprint


def _id(n):
    return type(n) is int and 0 < n < 2**63


def _digest(value):
    return sha256(json_text(value).encode()).hexdigest()


def _timestamp(value):
    if not isinstance(value, str) or len(value) > 64:
        return None
    try:
        dt = _utc(value)
        return dt.timestamp() if dt is not None else None
    except (OverflowError, ValueError, OSError):
        return None


def _object(text):
    try:
        value = json.loads(text)
        return value if isinstance(value, dict) else {}
    except (ValueError, TypeError, RecursionError):
        return {}


def _metadata(start=None, end=None, elapsed=None, timer=None, distance=None,
              sport="unknown", subtype="unknown", state_kind=None):
    return dict(start=start, end=end, elapsed_s=elapsed, timer_or_moving_s=timer,
                distance_m=distance, sport=sport, subtype=subtype, state_kind=state_kind,
                time_s=[], state_intervals=[])


def _valid_states(states, duration):
    if not isinstance(states, list) or len(states) > MAX_POINTS + 2:
        return False
    last = 0
    for item in states:
        if not isinstance(item, list) or len(item) != 3:
            return False
        left, right, state = item
        if (_number(left) is None or left != last or _number(right) is None
                or not left < right <= duration + .000001
                or state not in ("active", "paused", "unknown")):
            return False
        last = right
    return abs(last - duration) <= .000001


def _detail(row, provider):
    payload = _object(row["payload"])
    m = payload.get("matching")
    if not isinstance(m, dict) or row["rules_version"] != NORMALIZATION_RULES:
        return None
    start, end = (_timestamp(m.get(k)) for k in ("start_utc", "end_utc"))
    elapsed = _number(m.get("elapsed_s"))
    if (start is None or end is None or not 0 < end - start <= MAX_DURATION or elapsed is None
            or abs(end - start - elapsed) > 1):
        return None
    duration = end - start
    sport, subtype = m.get("sport"), m.get("subtype")
    if sport not in _SPORTS or subtype not in _SUBTYPES:
        return None
    times, states = m.get("time_s"), m.get("state_intervals")
    if (not isinstance(times, list) or len(times) > MAX_POINTS
            or any(_number(t, high=duration + .000001) is None for t in times)
            or any(a >= b for a, b in zip(times, times[1:], strict=False))
            or not _valid_states(states, duration)):
        return None
    data = _metadata(start, end, elapsed, _number(m.get("timer_or_moving_s"), high=elapsed),
                     _number(m.get("distance_m")), sport, subtype,
                     "moving" if provider == "strava" else "timer")
    data.update(time_s=times, state_intervals=states)
    for key, low, high in (("distance_series_m", 0, 2**53 - 1), ("hr_series_bpm", 1, 254)):
        values = m.get(key)
        if values is not None:
            if (not isinstance(values, list) or len(values) != len(times)
                    or any(v is not None and _number(v, low, high) is None for v in values)):
                return None
            valid = [v for v in values if v is not None]
            if low == 0 and any(a > b for a, b in zip(valid, valid[1:], strict=False)):
                return None
        data[key] = values
    try:
        if _digest(["matching-content-v1", m]) != row["matching_fingerprint"]:
            return None
    except (ValueError, TypeError, RecursionError, UnicodeError):
        return None
    data["trusted_bounds"] = True
    conflict = ("strava_moving_time_conflict" if provider == "strava"
                else "fit_timer_duration_conflict")
    codes = payload.get("limitations")
    limitations = []
    recorded = None
    if not isinstance(codes, list):
        codes = []
    if provider == "strava" and "conflicting_strava_sport" in codes:
        data["conflicting_strava_sport"] = True
    if conflict in codes:
        limitations.append(conflict)
        if _valid_states(payload.get("source_state_intervals"), duration):
            recorded = data["identity_state_intervals"] = payload["source_state_intervals"]
        else:
            limitations.append("recorded_state_unusable")
    # Both inputs live outside the legacy matching fingerprint used by decisions.
    extra = [recorded, data.get("conflicting_strava_sport", False)]
    digest = _digest(extra) if any(extra) else None
    return Input(row["id"], None, row["matching_fingerprint"], data,
                 identity_input_digest=digest, identity_limitations=tuple(limitations))


def _selected_normalized(db, source, provider):
    """Return the selected acquisition, selection limitation, and its bounded evidence row."""
    schema12 = enabled(db)
    # COROS can select a previously retained acquisition after a successful refresh.
    # Look up normalized evidence by that selection, not by acquisition recency.
    ref, reason = head(db, source, provider, schema12=schema12)
    if reason is not None:
        return ref, reason, None
    restriction = 'strava_snapshot_id' if provider == 'strava' else 'coros_fit_acquisition_id'
    if schema12 and ref is not None:
        work = db.execute('SELECT input_id,evidence_state FROM match_work WHERE source_id=?',
                          (source,)).fetchone()
        if work is not None and work[0] == ref and work[1] not in ('pending', 'detailed'):
            return ref, 'normalized_input_unavailable', None
    row = db.execute(
        f"""SELECT id, rules_version, matching_fingerprint,
                   CASE WHEN length(CAST(evidence_json AS BLOB)) <= ? THEN evidence_json END payload
            FROM normalized_evidence_versions WHERE source_id=? AND {restriction}=?
            ORDER BY id DESC LIMIT 1""",
        (MAX_EVIDENCE_BYTES, source, ref),
    ).fetchone()
    return ref, None, row


def _selected_summary(db, source):
    summary = db.execute(
        """SELECT a.id, CASE WHEN length(CAST(a.evidence_json AS BLOB)) <= 4096
                             THEN a.evidence_json END AS payload,
                  a.evidence_schema_version, a.matching_fingerprint, a.component
           FROM current_components c JOIN component_acquisitions a
             ON a.id=c.acquisition_id AND a.source_record_id=c.source_record_id
             AND a.component=c.component
           WHERE c.source_record_id=? AND c.component='summary' AND a.status='success'
           """, (source,),
    ).fetchone()
    if summary is None:
        summary = db.execute(
            """SELECT id, CASE WHEN length(CAST(evidence_json AS BLOB)) <= 4096
                                 THEN evidence_json END AS payload, evidence_schema_version,
                      matching_fingerprint, component
               FROM component_acquisitions
               WHERE source_record_id=? AND component='legacy_summary' AND status='evidence_only'
               ORDER BY id DESC LIMIT 1""", (source,),
        ).fetchone()
    return summary


def _summary_data(evidence, provider):
    # COROS history codes are identity, not FIT session measurements. Do not map them.
    sport = evidence.get("sport")
    if provider == "strava" and isinstance(sport, str):
        sport, subtype = _STRAVA_SPORTS.get(sport, ("unknown", "unknown"))
        if subtype == "outdoor":  # Projected summary has no verified trainer flag.
            subtype = "unknown"
    else:
        sport, subtype = (sport if sport in ("running", "cycling") else "unknown"), "unknown"
    explicit_subtype = evidence.get("sport_subtype")
    if explicit_subtype in ("outdoor", "virtual", "unknown"):
        subtype = explicit_subtype
    elif explicit_subtype == "e_bike":
        subtype = "ebike"
    return _metadata(_timestamp(evidence.get("started_at_utc")),
                     _timestamp(evidence.get("ended_at_utc")),
                     _number(evidence.get("elapsed_seconds")),
                     _number(evidence.get("timer_seconds")),
                     _number(evidence.get("distance_m")), sport, subtype)


def _input(db, source, provider):
    _, _, row = _selected_normalized(db, source, provider)
    if row is not None and (detail := _detail(row, provider)) is not None:
        return detail
    summary = _selected_summary(db, source)
    evidence = (_object(summary["payload"])
                if summary is not None and summary["evidence_schema_version"] == 1 else {})
    data = _summary_data(evidence, provider)
    limitations = ["normalized_evidence_unusable" if row is not None else "no_normalized_evidence"]
    if summary is None or not evidence:
        limitations.append("no_projected_metadata")
    return Input(row["id"] if row is not None else None, summary["id"] if summary else None,
                 _digest(["projected-match-v1", data]), data, tuple(limitations))


def _source(db, source):
    return db.execute(
        """SELECT s.provider, l.activity_id FROM source_records s LEFT JOIN source_links l
           ON l.source_record_id=s.id WHERE s.id=?""", (source,),
    ).fetchone()


def _pool(db, source, provider, anchor, link, limit, *, selected_start=None):
    other = _PROVIDERS[provider]
    found = {}
    capped = False
    if link is not None:
        rows = db.execute(
            """SELECT source_record_id, provider FROM source_links INDEXED BY match_link_activity
               JOIN source_records ON id=source_record_id WHERE source_links.activity_id=?
               ORDER BY source_record_id LIMIT ?""", (link, limit + 2),
        ).fetchall()
        capped = len(rows) > limit + 1
        for row in rows:
            if row["provider"] == other:
                found[row["source_record_id"]] = None
    if anchor is not None:
        center = anchor / 86400 + 2440587.5
        half = (WINDOW_SECONDS + .001) / 86400
        bounds = (center - half, center + half, MAX_INDEX_HITS + 1)
        start_rows = db.execute(
            f"""SELECT source_record_id FROM component_acquisitions INDEXED BY match_summary_start
                WHERE {SUMMARY_ROLE} AND {SUMMARY_START} BETWEEN ? AND ?
                ORDER BY {SUMMARY_START}, source_record_id LIMIT ?""", bounds,
        ).fetchall()
        index, input_column = (
            ("match_strava_start", "strava_snapshot_id") if other == "strava"
            else ("match_coro_start", "coros_fit_acquisition_id")
        )
        detail_rows = db.execute(
            f"""SELECT source_id
                FROM normalized_evidence_versions INDEXED BY {index}
                WHERE {input_column} IS NOT NULL AND {_NORMALIZED} BETWEEN ? AND ?
                ORDER BY {_NORMALIZED}, source_id LIMIT ?""", bounds,
        ).fetchall()
        # Limit index work before filtering. Historical versions and same-provider
        # summary hits may consume the budget; never call an overfull search unique.
        checked = set(found)
        for rows in (start_rows, detail_rows):
            capped |= len(rows) > MAX_INDEX_HITS
            for (candidate,) in rows[:MAX_INDEX_HITS]:
                if not _id(candidate) or candidate in checked:
                    continue
                checked.add(candidate)
                record = _source(db, candidate)
                if record is None or record[0] != other:
                    continue
                start = (_input(db, candidate, other).data['start'] if selected_start is None
                         else selected_start(candidate))
                if start is not None and abs(start - anchor) <= WINDOW_SECONDS:
                    found[candidate] = abs(start - anchor)
    ids = sorted(found, key=lambda i: (-1 if found[i] is None else found[i], i))
    return ids[:limit], capped or len(ids) > limit


def _save(db, source, candidate, a, b, result):
    key = _digest([source, candidate, a.refs(), b.refs(), RULES_VERSION, result])
    existing = db.execute("SELECT id FROM match_assessments WHERE assessment_key=?",
                          (key,)).fetchone()
    if existing is not None:
        return existing[0]
    return db.execute(
        f"""INSERT INTO match_assessments VALUES ({next_positive_rowid_sql('match_assessments')},
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
        (source, candidate, a.normalized, b.normalized, a.summary, b.summary,
         a.fingerprint, b.fingerprint, RULES_VERSION, key, json_text(result)),
    ).fetchone()[0]


def assess(store, source, *, limit=MAX_CANDIDATES, migrate=False):
    if not _id(source) or type(limit) is not int or not 1 <= limit <= MAX_CANDIDATES:
        raise MatchError("Invalid local source ID or candidate limit")
    with _migrated_namespace(store, migrate=migrate) as namespace, namespace.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        return _assess(db, source, limit=limit)


def _assess(db, source, *, limit=MAX_CANDIDATES, known=(), publish_generation=None):
    # Known pairs have a separate paging budget: an old distant match must not
    # displace a new candidate or reduce its confidence merely by being distant.
    record = _source(db, source)
    if record is None or record[0] not in _PROVIDERS:
        raise MatchError("Supported local source not found")
    provider, link = record
    a = _input(db, source, provider)
    candidates, capped = _pool(db, source, provider, a.data['start'], link, limit)
    assessed = []
    incomplete = a.data['start'] is None
    for candidate in dict.fromkeys([*candidates, *known]):
        other, other_link = _source(db, candidate)
        b = _input(db, candidate, other)
        links = (link, other_link)
        result = compare(a.data, b.data, links)
        # The historical input hashes remain decision keys. Guard the additional
        # v2 comparison inputs separately so a rules update alone never reopens a rejection.
        result.update(identity_input_digests=[a.identity_input_digest, b.identity_input_digest],
                      canonical_ids=links, candidate_limit=limit, start_window_s=WINDOW_SECONDS,
                      sports=[a.data['sport'], b.data['sport']],
                      subtypes=[a.data['subtype'], b.data['subtype']])
        for prefix, item in (('source', a), ('candidate', b)):
            result['limitations'].extend(
                f'{prefix}_{code}' for code in (*item.limitations, *item.identity_limitations)
            )
        if candidate in candidates and (
            (result['eligibility'] == 'eligible' and not result['plausible'])
            or 'normalized_evidence_unusable' in b.limitations
            or (result['residuals']['utc_start_s'] is not None
                and abs(result['residuals']['utc_start_s']) > WINDOW_SECONDS)
        ):
            incomplete = True
        assessed.append((candidate, b, result))
    plausible = sum(r['plausible'] for c, _, r in assessed if c in candidates)
    output = []
    for candidate, b, result in assessed:
        # The published queue is conservative across both directions of a bounded
        # search, including nearby candidates whose metadata makes them implausible.
        unknown = (candidate not in candidates or capped or incomplete
                   or (publish_generation is not None and len(candidates) > 1))
        if result['plausible'] and plausible == 1 and not unknown:
            reverse, overflow = _pool(db, candidate, _PROVIDERS[provider], b.data['start'],
                                      result['canonical_ids'][1], limit)
            unknown = overflow or any(other != source for other in reverse)
        ambiguity = ('multiple_plausible' if plausible > 1 else
                     'not_fully_assessed' if unknown else 'none_detected')
        result.update(ambiguity=ambiguity, plausible_count=plausible,
                      candidate_cap_reached=capped, unassessed_competitors=unknown)
        if ambiguity != 'none_detected' and result['confidence'] == 'high':
            result['confidence'] = 'medium'
        assessment_id = _save(db, source, candidate, a, b, result)
        if publish_generation is not None:
            db.execute('''INSERT INTO match_current_pairs VALUES (?,?,?,?,?)
                          ON CONFLICT(pair_low,pair_high) DO UPDATE SET
                            assessment_id=excluded.assessment_id,
                            generation=excluded.generation, active=excluded.active
                          WHERE match_current_pairs.generation<excluded.generation
                             OR (match_current_pairs.generation=excluded.generation
                                 AND (excluded.active OR NOT match_current_pairs.active))''',
                       (*sorted((source, candidate)), assessment_id, publish_generation,
                        int(candidate in candidates)))
        output.append(dict(id=assessment_id, candidate_id=candidate,
                           confidence=result['confidence'], eligibility=result['eligibility'],
                           ambiguity=ambiguity))
    return dict(source_id=source, rules_version=RULES_VERSION, candidate_limit=limit,
                start_window_s=WINDOW_SECONDS, candidate_cap_reached=capped,
                missing_search_anchor=a.data['start'] is None, plausible_count=plausible,
                assessments=output)
