"""Offline repair from the latest locally retained COROS FIT request."""

from dataclasses import dataclass

from .coros_commands import CorosCommandError, _activity_pair
from .coros_fit import _response_reference
from .downloads import DownloadError
from .legacy_fit import _DIGEST, _MAX_JSON, _object, _Unresolved
from .live_fit import _namespace, checked_source, commit_live_fit


class FitReprocessError(ValueError):
    """A fixed, safe-to-display replay rejection code."""


@dataclass(frozen=True)
class FitReprocessResult:
    source_id: int
    status: str = 'reprocessed'


def _latest_response(db, pair):
    # Request pointers are written under the writer lock by _request_fit, in observation order.
    key = f"coros:fit_request:{pair['labelId']}:{pair['sportType']}"
    row = db.execute(
        'SELECT CASE WHEN length(CAST(value_json AS BLOB))<=? THEN value_json END '
        'FROM state WHERE key=?', (4096, key),
    ).fetchone()
    if row is None:
        raise _Unresolved('missing_retained_response')
    value = _object(row[0], 'invalid_response_reference')
    provenance = value.get('provenance')
    if value.get('status') != 'available' or not isinstance(provenance, dict):
        raise _Unresolved('invalid_response_reference')
    path, digest = provenance.get('path'), provenance.get('sha256')
    _, tool, observation_id = _response_reference(path, digest)
    if ('observation_id' in provenance) != (observation_id is not None) or (
        provenance.get('observation_id') != observation_id
    ):
        raise _Unresolved('invalid_response_reference')
    return tool, {'path': path, 'sha256': digest, 'observation_id': observation_id}


def _check_reprocess_selection(db, source_id, pair, provenance, *, intent_id=None):
    # Never use a newer intent ID to replace a FIT, even when the bytes happen to match.
    if db.execute('SELECT 1 FROM live_fit_current WHERE source_id=?', (source_id,)).fetchone():
        raise _Unresolved('current_fit_exists')
    if db.execute(
        'SELECT 1 FROM live_fit_intents WHERE source_record_id=? '
        'AND reprocess_provenance_json IS NULL LIMIT 1', (source_id,),
    ).fetchone():
        raise _Unresolved('live_fit_intent_exists')
    if intent_id is None and db.execute(
        'SELECT 1 FROM live_fit_intents WHERE source_record_id=? '
        'AND response_sha256=? AND response_path=? LIMIT 1',
        (source_id, provenance['sha256'], provenance['path']),
    ).fetchone():
        raise _Unresolved('reprocess_intent_exists')
    if _latest_response(db, pair)[1] != provenance:
        raise _Unresolved('response_not_latest')
    if not db.execute(
        """SELECT 1 FROM coros_fit_jobs WHERE source_id=? AND label_id=? AND sport_type=?
           AND (state IN ('pending','retry','blocked','exhausted') OR (
               state='requested' AND reason='interrupted' AND attempts>0
               AND request_observation_id=?
           ))""",
        (source_id, pair['labelId'], pair['sportType'], provenance['observation_id']),
    ).fetchone():
        raise _Unresolved('ineligible_fit_job')


def validate_reprocess_selection(source_id, response=None):
    if type(source_id) is not int or not 1 <= source_id < (1 << 63):
        raise FitReprocessError('invalid_source_id')
    if response is not None and (not isinstance(response, str) or not _DIGEST.fullmatch(response)):
        raise FitReprocessError('invalid_response_reference')


def reprocess_fit(store, source_id, *, response=None, migrate=False) -> FitReprocessResult:
    """Process one embedded envelope, without charging an attempt or opening a provider client."""
    validate_reprocess_selection(source_id, response)
    with _namespace(store, store.path.parent, join_writer=True) as namespace:
        if migrate:
            store.migrate()
            namespace.check()
        try:
            with namespace.connection() as db:
                if not db.execute('SELECT 1 FROM schema_migrations WHERE version=15').fetchone():
                    raise _Unresolved('schema_15_required')
                row = db.execute(
                    'SELECT CASE WHEN length(CAST(external_id AS BLOB))<=? THEN external_id END, '
                    'CASE WHEN length(CAST(sport AS BLOB))<=20 THEN sport END '
                    "FROM source_records WHERE id=? AND provider='coros'", (_MAX_JSON, source_id),
                ).fetchone()
                if row is None:
                    raise _Unresolved('source_identity_mismatch')
                try:
                    sport = int(row[1])
                    if str(sport) != row[1]:
                        raise ValueError
                    pair = _activity_pair(row[0], sport)
                except (ValueError, TypeError, CorosCommandError):
                    raise _Unresolved('source_identity_mismatch') from None
                source = checked_source(db, pair, snapshot=True)
                if source[0] != source_id:
                    raise _Unresolved('source_identity_mismatch')
                tool, provenance = _latest_response(db, pair)
                if response is not None and provenance['sha256'] != response:
                    raise _Unresolved('response_not_latest')
                _check_reprocess_selection(db, source_id, pair, provenance)
            commit_live_fit(
                namespace, pair, source, tool=tool, provenance=provenance, reprocess=True,
            )
        except _Unresolved as exc:
            raise FitReprocessError(str(exc)) from None
        except CorosCommandError:
            raise FitReprocessError('invalid_response_delivery') from None
        except DownloadError:
            raise FitReprocessError('invalid_fit') from None
    return FitReprocessResult(source_id)
