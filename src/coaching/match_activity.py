"""Read display-only identifiers for the evidence cited by a match assessment."""

import unicodedata
from datetime import UTC, datetime
from functools import lru_cache

from . import match_service as matching
from .acquisition_storage import _sha256
from .activity_review import _projected_summary

_DERIVED_END = 'derived_from_start_date_plus_elapsed_time'


def _utc_iso(epoch):
    if epoch is not None:
        try:
            return datetime.fromtimestamp(epoch, UTC).isoformat()
        except (ValueError, OverflowError, OSError):
            pass
    return None


def _activity_measurements(db, source, provider, normalized, summary, fingerprint):
    """Read the assessment's version, never the latest version as a substitute."""
    derived = False
    if matching._id(summary):
        row = db.execute(
            """SELECT CASE WHEN length(CAST(evidence_json AS BLOB)) <= 4096
                           THEN evidence_json END AS payload,
                      CASE WHEN length(CAST(provenance_json AS BLOB)) <= 4096
                           THEN provenance_json END AS provenance,
                      evidence_schema_version, matching_fingerprint
               FROM component_acquisitions WHERE id=? AND source_record_id=?
               AND ((component='summary' AND status='success') OR
                    (component='legacy_summary' AND status='evidence_only'))""",
            (summary, source),
        ).fetchone()
        evidence = _projected_summary(row) if row is not None else None
        if evidence is None:
            return {}
        data = matching._summary_data(evidence, provider)
        if matching._digest(['projected-match-v1', data]) != fingerprint:
            return {}
        derived = matching._object(row['provenance']).get('ended_at_utc') == _DERIVED_END
    elif matching._id(normalized):
        row = db.execute(
            """SELECT id, rules_version, matching_fingerprint,
                      CASE WHEN length(CAST(evidence_json AS BLOB)) <= ?
                           THEN evidence_json END AS payload
               FROM normalized_evidence_versions WHERE id=? AND source_id=?""",
            (matching.MAX_EVIDENCE_BYTES, normalized, source),
        ).fetchone()
        if row is None or row['matching_fingerprint'] != fingerprint:
            return {}
        item = matching._detail(row, provider)
        if item is None:
            return {}
        data = item.data
        # Normalized Strava anchors use detail start + elapsed; FIT has a session end.
        derived = provider == 'strava'
    else:
        return {}
    return dict(start_utc=_utc_iso(data['start']), end_utc=_utc_iso(data['end']),
                end_derived=derived and data['end'] is not None, elapsed_s=data['elapsed_s'],
                distance_m=data['distance_m'], sport=data['sport'], subtype=data['subtype'])


def _plain_title(value):
    if not isinstance(value, str) or '/' in value or '\\' in value:
        return None  # Do not display path/URL-like names.
    # Allow normal whitespace but omit titles containing terminal or Unicode format controls.
    for char in value:
        if not char.isprintable() and char not in ' \t\r\n':
            return None
    # Bound the display even for wide Unicode and combining-mark runs.
    title = ' '.join(value.split())
    width = 0
    for index, char in enumerate(title):
        width += 2 if unicodedata.east_asian_width(char) in ('W', 'F') else 1
        if width > 28:
            return title[:index].rstrip() + '…'
    return title or None


def _current_title(db, source, provider):
    if provider != 'strava':
        return None
    row = db.execute(
        """SELECT s.external_id, a.raw_sha256,
                  CASE WHEN length(CAST(a.raw_json AS BLOB)) <= 65536
                       THEN a.raw_json END AS payload
           FROM current_components c JOIN component_acquisitions a
             ON a.id=c.acquisition_id AND a.source_record_id=c.source_record_id
             AND a.component=c.component
           JOIN source_records s ON s.id=c.source_record_id
           WHERE c.source_record_id=? AND c.component='summary' AND a.status='success'""",
        (source,),
    ).fetchone()
    if row is None or row['payload'] is None or _sha256(row['payload']) != row['raw_sha256']:
        return None
    payload = matching._object(row['payload'])
    identifier = payload.get('id')
    if not matching._id(identifier) or str(identifier) != row['external_id']:
        return None
    return _plain_title(payload.get('name'))


def activity_context(db):
    """Reuse per-source and per-assessment-reference reads within one transaction."""
    measurements = lru_cache(maxsize=2 * matching.MAX_LIST)(_activity_measurements)
    titles = lru_cache(maxsize=2 * matching.MAX_LIST)(_current_title)

    def activities(row, providers):
        result = []
        for side, provider in zip(('source', 'candidate'), providers, strict=True):
            source = row[f'{side}_id']
            fields = measurements(db, source, provider, row[f'{side}_normalized_id'],
                                  row[f'{side}_summary_id'], row[f'{side}_fingerprint'])
            result.append(dict(**fields, title=titles(db, source, provider)))
        return result

    return activities
