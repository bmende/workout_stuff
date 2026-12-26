"""Preview-first local decisions. Every application rebuilds its preview under lock."""

import re
from datetime import UTC, datetime
from hmac import compare_digest

from . import match_service as matching
from .acquisition_storage import json_text
from .live_fit import _namespace
from .match_freshness import is_current, pool_snapshot, source_work
from .match_service import MatchError, _digest, _id, _input, _object, _source, _timestamp
from .normalized_evidence import _number
from .sqlite_ids import next_positive_rowid_sql
from .storage import utc_now

_CLASSES = ("run", "outdoor_ride", "virtual_ride", "ebike_ride", "unknown")
_REVIEWABLE_CLASSES = (*_CLASSES, "running", "cycling")  # Recognized legacy labels.
_FIELDS = ("sport_class", "started_at_utc", "distance_m")
_ROLES = {"confirm", "reject", "unlink", "primary"}
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9:.,+Z-]{5,32}", re.ASCII)


class HardMatchConflict(MatchError):
    """This pair can be rejected, but cannot be linked."""


def valid_token(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _assessment(db, assessment_id):
    row = db.execute("SELECT * FROM match_assessments WHERE id=?", (assessment_id,)).fetchone()
    if row is None:
        raise MatchError("Local assessment not found")
    return row


def _pair(row):
    pair = row["source_id"], row["candidate_id"]
    if not all(map(_id, pair)) or pair[0] == pair[1]:
        raise MatchError("Invalid stored assessment source IDs")
    return pair


def _evidence_key(pair, fingerprints):
    # Fixed-width hashes in local source order; SQLite checks against the assessment.
    return "".join(fingerprint for _, fingerprint in sorted(zip(pair, fingerprints, strict=True)))


def _rejection(db, pair, evidence_key):
    return db.execute(
        """SELECT id, assessment_id, evidence_key FROM match_decisions
           WHERE action='reject' AND pair_low=? AND pair_high=?
           ORDER BY (evidence_key=?) DESC, id DESC LIMIT 1""",
        (*sorted(pair), evidence_key),
    ).fetchone()


def _current(db, row, cache=None):
    pair = _pair(row)
    found = []
    for source in pair:
        if cache is None or source not in cache:
            record = _source(db, source)
            if record is None or record[0] not in ("strava", "coros"):
                raise MatchError("Supported local source not found")
            item = (record[1], _input(db, source, record[0]))
            if cache is not None:
                cache[source] = item
        else:
            item = cache[source]
        found.append(item)
    links, inputs = zip(*found, strict=True)
    fingerprints = tuple(item.fingerprint for item in inputs)
    fresh = fingerprints == (row["source_fingerprint"], row["candidate_fingerprint"])
    if row["rules_version"] != "local-match-v1":
        payload = row["payload"] if "payload" in row.keys() else row["result_json"]
        fresh &= _object(payload).get("identity_input_digests") == [
            item.identity_input_digest for item in inputs
        ]
    return links, inputs, fresh, _evidence_key(pair, fingerprints)


def decision_status(db, row, cache=None):
    """Return only local IDs and fixed labels, including a prior rejection if present."""
    links, _, fresh, key = _current(db, row, cache)
    prior = _rejection(db, _pair(row), key)
    same_evidence = prior is not None and prior["evidence_key"] == key
    if links[0] is not None and links[0] == links[1]:
        status = "already_resolved"
    elif all(link is not None for link in links):
        status = "different_canonical_groups"
    elif same_evidence:
        status = "rejected"
    elif not fresh or row["rules_version"] != matching.RULES_VERSION:
        status = "reassessment_required"
    elif _object(row["payload"]).get("canonical_ids") != list(links):
        status = "reassessment_required"
    elif _object(row["payload"]).get("eligibility") != "eligible":
        status = "ineligible"
    else:
        status = "reopened_evidence_changed" if prior is not None else "undecided"
    return dict(status=status, prior_rejection_id=prior["id"] if prior else None,
                prior_rejection_assessment_id=prior["assessment_id"] if prior else None,
                rejection_matches_current_evidence=same_evidence)


def _class(data):
    if data["sport"] == "running":
        return "run"
    if data["sport"] == "cycling":
        return {"outdoor": "outdoor_ride", "virtual": "virtual_ride",
                "ebike": "ebike_ride"}.get(data["subtype"], "unknown")
    return "unknown"


def _values(item, source):
    start = item.data["start"]
    values = dict(sport_class=_class(item.data),
                  started_at_utc=datetime.fromtimestamp(start, UTC).isoformat()
                  if start is not None else None, distance_m=item.data["distance_m"])
    available = {key: value is not None and value != "unknown" for key, value in values.items()}
    return dict(values=values, primary_source_id=source, provenance={
        key: dict(source_id=source, matching_fingerprint=item.fingerprint)
        if available[key] else dict(kind="unknown") for key in _FIELDS
    })


def _quality(item, source):
    values = _values(item, source)["values"]
    return (sum(v is not None and v != "unknown" for v in values.values()),
            item.normalized is not None and not item.limitations, -source)


def _revision(db, sql, args):
    return db.execute(sql, args).fetchone()[0]


def _canonical(db, activity):
    row = db.execute(
        """SELECT sport_class, started_at_utc, distance_m, origin, active, primary_source_id,
                  provenance_json FROM activities LEFT JOIN canonical_lifecycle
                  ON activity_id=activities.id WHERE activities.id=?""", (activity,),
    ).fetchone()
    if row is None or not _id(activity):
        raise MatchError("Local canonical not found")
    values = {key: row[key] for key in _FIELDS}
    # Do not silently sanitize a legacy value and present it as an exact proposal.
    start, distance = values["started_at_utc"], values["distance_m"]
    if (values["sport_class"] not in _REVIEWABLE_CLASSES
            or (start is not None and (not isinstance(start, str) or not _TIMESTAMP.fullmatch(start)
                                      or _timestamp(start) is None))
            or (distance is not None and _number(distance) is None)):
        raise MatchError("Canonical values cannot be safely reviewed")
    members = [link[0] for link in db.execute(
        "SELECT source_record_id FROM source_links WHERE activity_id=? ORDER BY source_record_id",
        (activity,),
    )]
    primary = row["primary_source_id"]
    if any(not _id(member) for member in members) or (
        primary is not None and primary not in members
    ):
        raise MatchError("Invalid canonical associations")
    if row["origin"] is None:
        provenance = {key: dict(kind="standalone") for key in _FIELDS}
    else:
        raw = _object(row["provenance_json"])
        provenance = {}
        for key in _FIELDS:
            ref = raw.get(key)
            if isinstance(ref, dict) and ref.get("kind") in ("standalone", "unknown"):
                provenance[key] = dict(kind=ref["kind"])
            elif (isinstance(ref, dict) and _id(ref.get("source_id"))
                  and valid_token(ref.get("matching_fingerprint"))):
                provenance[key] = dict(source_id=ref["source_id"],
                                       matching_fingerprint=ref["matching_fingerprint"])
            else:
                raise MatchError("Invalid canonical provenance")
    revision = _revision(db, "SELECT max(id) FROM match_decisions WHERE activity_id=?", (activity,))
    return dict(activity_id=activity, origin=row["origin"] or "standalone",
                active=row["active"] != 0, primary_source_id=primary, values=values,
                provenance=provenance, source_ids=members, revision=revision)


def _pair_preview(db, action, subject, option, *, queue=False):
    row = _assessment(db, subject)
    pair = _pair(row)
    links, inputs, fresh, evidence_key = _current(db, row)
    if queue:
        pool = pool_snapshot(db)
        publication = db.execute(
            'SELECT assessment_id, active, generation FROM match_current_pairs '
            'WHERE pair_low=? AND pair_high=?',
            tuple(sorted(pair)),
        ).fetchone()
        work = [source_work(db, source) for source in pair]
        if (publication is None or (publication['assessment_id'], publication['active']) != (
                subject, 1) or all(link is not None for link in links)
                or not is_current(row, publication['generation'], pool, links, inputs,
                                  work, row['result_json'])):
            raise MatchError('Assessment is no longer available in the review queue')
    result = _object(row["result_json"])
    if (not fresh or row["rules_version"] != matching.RULES_VERSION
            or result.get("canonical_ids") != list(links)):
        raise MatchError("Assessment is stale; reassess the pair")
    current = matching.compare(inputs[0].data, inputs[1].data, links)
    if current["eligibility"] == "already_resolved":
        if action == "reject":
            raise MatchError("Unlink explicitly before rejecting a resolved pair")
        raise MatchError("Pair is already resolved; no new confirmation is needed")
    if action == "confirm" and (
        result.get("eligibility") != "eligible" or current["eligibility"] != "eligible"
        or result.get("contradictions") != [] or current["contradictions"]
    ):
        raise HardMatchConflict("Hard conflicts cannot be confirmed")
    prior = _rejection(db, pair, evidence_key)
    blocked = prior is not None and prior["evidence_key"] == evidence_key
    if blocked:
        raise MatchError("Current evidence is already rejected")
    canonicals = [_canonical(db, activity) for activity in sorted(set(links) - {None})]
    if any(not item["active"] for item in canonicals):
        raise MatchError("Cannot use inactive canonical associations")
    after = None
    if action == "confirm":
        if canonicals:
            if option is not None:
                raise MatchError("Use a separate primary change for an existing canonical")
            existing, = canonicals
            after = {**existing, "source_ids": sorted(set(existing["source_ids"]) | set(pair))}
        else:
            if option is not None and option not in pair:
                raise MatchError("Primary must be one of the matched sources")
            selected = pair.index(option) if option is not None else max(
                range(2), key=lambda i: _quality(inputs[i], pair[i]))
            after = dict(activity_id=None, origin="match", active=True, source_ids=sorted(pair),
                         **_values(inputs[selected], pair[selected]))
    # Match assessment output is independently allowlisted, and is included in the preview.
    from .match_output import _view

    review = _view({**dict(row), "payload": row["result_json"]}, details=True)
    guard = [row["assessment_key"], evidence_key, prior["id"] if prior else None, [
        _last_unlink(db, source) for source in pair]]
    if queue:
        guard.append(pool[0])
    return dict(assessment=review, canonicals_before=canonicals, canonical_after=after,
                prior_rejection_id=prior["id"] if prior else None,
                reopened_evidence_changed=prior is not None), guard, pair, evidence_key


def _last_unlink(db, source):
    return _revision(
        db, "SELECT max(id) FROM match_decisions WHERE action='unlink' AND subject_id=?", (source,)
    )


def _lifecycle_preview(db, action, subject, option):
    if action == "unlink":
        record = _source(db, subject)
        if record is None or record[1] is None:
            raise MatchError("Local source is not linked")
        activity = record[1]
    else:
        activity = subject
    before = _canonical(db, activity)
    if not before["active"]:
        raise MatchError("Canonical is inactive")
    after = dict(before)
    if action == "unlink":
        remaining = after["source_ids"] = [s for s in before["source_ids"] if s != subject]
        if before["primary_source_id"] == subject:
            if remaining and option is None:
                raise MatchError("Removing the primary requires an explicit replacement")
            if not remaining:
                after.update(primary_source_id=None, active=before["origin"] != "match")
        elif option is not None:
            raise MatchError("A replacement is allowed only when removing the primary")
    if option is not None:
        if option not in after["source_ids"]:
            raise MatchError("Replacement must be a remaining linked source")
        provider, _ = _source(db, option)
        if provider not in ("strava", "coros"):
            raise MatchError("Unsupported replacement source")
        input_ = _input(db, option, provider)
        after.update(_values(input_, option))
        guard = [input_.fingerprint]
    else:
        guard = []
    return dict(canonicals_before=[before], canonical_after=after), guard, (), None


def _write_canonical(db, after, now):
    activity = after["activity_id"]
    values = tuple(after["values"][key] for key in _FIELDS)
    if activity is None:
        activity = db.execute(
            f"""INSERT INTO activities(id, sport_class, started_at_utc, distance_m, created_at)
                VALUES ({next_positive_rowid_sql('activities')}, ?, ?, ?, ?) RETURNING id""",
            (*values, now),
        ).fetchone()[0]
    else:
        db.execute("UPDATE activities SET sport_class=?, started_at_utc=?, distance_m=? WHERE id=?",
                   (*values, activity))
    state = after["active"], after["primary_source_id"], json_text(after["provenance"])
    updated = db.execute("""UPDATE canonical_lifecycle SET active=?, primary_source_id=?,
                            provenance_json=? WHERE activity_id=?""", (*state, activity))
    if not updated.rowcount:
        db.execute("""INSERT INTO canonical_lifecycle(
                       activity_id, origin, active, primary_source_id, provenance_json)
                       VALUES (?, ?, ?, ?, ?)""",
                   (activity, after["origin"], *state))
    return activity


def _apply(db, review, pair, evidence_key, token):
    action, subject, option = (review[k] for k in ("action", "subject_id", "option_source_id"))
    after = review["canonical_after"]
    activity = after["activity_id"] if after is not None else None
    now = utc_now()
    if action == "confirm":
        if activity is None:
            activity = _write_canonical(db, after, now)
        for source in pair:
            linked = _source(db, source)[1]
            if linked is None:
                db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (source, activity, now))
            elif linked != activity:
                raise MatchError("Source cannot be reassigned")
    elif action == "unlink":
        db.execute("DELETE FROM source_links WHERE source_record_id=? AND activity_id=?",
                   (subject, activity))
        if after["primary_source_id"] != review["canonicals_before"][0]["primary_source_id"]:
            _write_canonical(db, after, now)
    elif action == "primary":
        _write_canonical(db, after, now)
    low, high = sorted(pair) if pair else (None, None)
    decision_id = db.execute(
        f"""INSERT INTO match_decisions VALUES ({next_positive_rowid_sql('match_decisions')},
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
        (action, subject if pair else None, low, high, evidence_key, subject, activity,
         option, token, json_text(review), now),
    ).fetchone()[0]
    return activity, decision_id


def _receipt(db, action, subject, option, token):
    # Replay trusts the service's receipt table; direct SQL inserts are unsupported.
    row = db.execute("SELECT * FROM match_decisions WHERE preview_token=?", (token,)).fetchone()
    if row is None:
        return None
    if (row["action"], row["subject_id"], row["option_source_id"]) != (action, subject, option):
        raise MatchError("Preview token belongs to a different decision")
    if action in ("confirm", "reject"):
        pair = _pair(_assessment(db, subject))
        if sorted(pair) != [row["pair_low"], row["pair_high"]]:
            raise MatchError("Invalid stored decision sources")
    if action == "confirm":
        for source in pair:
            link = _source(db, source)
            last_unlink = _last_unlink(db, source)
            if (link is None or link[1] != row["activity_id"]
                    or (last_unlink is not None and last_unlink > row["id"])):
                raise MatchError("Applied preview no longer has its original associations")
    return row["activity_id"], row["id"]


def review(store, action, subject, *, option=None, apply=None, text_details=False, queue=False):
    """Read-only unless given the token from a matching preview in this store."""
    if (action not in _ROLES or not _id(subject) or (option is not None and not _id(option))
            or (action == "reject" and option is not None)
            or (action == "primary" and option is None)
            or (apply is not None and not valid_token(apply))):
        raise MatchError("Invalid local decision arguments")
    with _namespace(store, store.path.parent, lock=apply is not None) as ns, ns.connection() as db:
        db.execute("BEGIN IMMEDIATE" if apply is not None else "BEGIN")
        return _review(db, action, subject, option=option, apply=apply,
                       text_details=text_details, queue=queue)


def _review(db, action, subject, *, option=None, apply=None, text_details=False, queue=False):
    # Explicit-ID receipts retain their existing replay behavior. The queue must
    # instead revalidate every live choice, even when another reviewer just applied it.
    if apply is not None and not queue:
        receipt = _receipt(db, action, subject, option, apply)
        if receipt is not None:
            activity, decision = receipt
            return dict(action=action, activity_id=activity, decision_id=decision, replayed=True)
    if action in ('confirm', 'reject'):
        proposal, guard, pair, key = _pair_preview(db, action, subject, option, queue=queue)
    else:
        proposal, guard, pair, key = _lifecycle_preview(db, action, subject, option)
    reviewed = dict(action=action, subject_id=subject, option_source_id=option, **proposal)
    nonce = db.execute('SELECT nonce FROM match_review_identity WHERE id=1').fetchone()[0]
    token = _digest(['local-queue-v1' if queue else 'local-review-v1', nonce,
                     matching.RULES_VERSION, reviewed, guard])
    if apply is None:
        if text_details and action == 'confirm':
            from .match_output import text_context

            row = _assessment(db, subject)
            context = text_context(db, {**dict(row), 'payload': row['result_json']})
            reviewed = {**reviewed, 'assessment': {**reviewed['assessment'], **context}}
        return dict(**reviewed, preview_token=token)
    if not compare_digest(apply, token):
        raise MatchError('Preview is stale; review current values before applying')
    activity, decision = _apply(db, reviewed, pair, key, token)
    return dict(action=action, activity_id=activity, decision_id=decision, replayed=False)


def auto_veto(db, pair):
    if _rejection(db, pair, '') is not None:
        return 'prior_rejection'
    if db.execute('SELECT 1 FROM auto_link_undos WHERE source_low=? AND source_high=?',
                  sorted(pair)).fetchone():
        return 'undo_suppression'
    manual = db.execute('''SELECT 1 FROM match_decisions d WHERE action='unlink'
                           AND subject_id IN (?,?) AND NOT EXISTS (
                             SELECT 1 FROM auto_link_undos u WHERE d.id IN
                               (u.unlink_nonprimary_id,u.unlink_primary_id)) LIMIT 1''', pair)
    if manual.fetchone():
        return 'manual_unlink'
    return None


def apply_auto(namespace, assessment_id, *, deadline):
    """Revalidate and apply a fresh create inside the held writer namespace."""
    from time import monotonic

    from .auto_link import evaluate

    with namespace.connection() as db:
        db.execute('BEGIN IMMEDIATE')
        proposal, reason = evaluate(db, assessment_id, require_enabled=True, deadline=deadline)
        if reason:
            return None, reason
        preview, guard, pair, key = _pair_preview(db, 'confirm', assessment_id, None, queue=True)
        after = preview['canonical_after']
        if (after['activity_id'] is not None or preview['canonicals_before']
                or after['primary_source_id'] != proposal['primary_source_id']):
            return None, 'matching_changed'
        nonce = db.execute('SELECT nonce FROM match_review_identity WHERE id=1').fetchone()[0]
        token = _digest(['auto-confirm-v1', nonce, proposal, guard])
        reviewed = dict(action='confirm', subject_id=assessment_id, option_source_id=None,
                        **preview)
        if monotonic() >= deadline:
            return None, 'time_budget'
        activity, decision = _apply(db, reviewed, pair, key, token)
        db.execute('INSERT INTO auto_link_audit VALUES (?,?,?,?,?,?,?)', (
            decision, assessment_id, activity, proposal['primary_source_id'],
            proposal['policy_version'], json_text(proposal['corroboration']),
            json_text(_canonical(db, activity)),
        ))
        return dict(**proposal, decision_id=decision, activity_id=activity), None


def undo_auto(store, decision_id, *, apply=None):
    """Preview or atomically undo an unchanged automatic create."""
    if not _id(decision_id) or (apply is not None and not valid_token(apply)):
        raise MatchError('Invalid automatic undo arguments')
    with _namespace(store, store.path.parent, lock=apply is not None) as namespace:
        with namespace.connection() as db:
            db.execute('BEGIN' if apply is None else 'BEGIN IMMEDIATE')
            return _undo_auto(db, decision_id, apply)


def _undo_auto(db, decision_id, apply):
    audit = db.execute('SELECT * FROM auto_link_audit WHERE decision_id=?',
                       (decision_id,)).fetchone()
    if audit is None:
        raise MatchError('Local automatic decision not found')
    activity = audit['activity_id']
    original = dict(action='auto_undo', decision_id=decision_id, activity_id=activity)
    undone = db.execute('SELECT * FROM auto_link_undos WHERE decision_id=?',
                        (decision_id,)).fetchone()
    if undone is not None:
        if apply is not None and not compare_digest(apply, undone['preview_token']):
            raise MatchError('Automatic undo preview is stale')
        receipts = [undone['unlink_nonprimary_id'], undone['unlink_primary_id']]
        return dict(**original, status='already_undone', replayed=apply is not None,
                    unlink_decision_ids=receipts)
    current = _canonical(db, activity)
    pair = sorted(_pair(_assessment(db, audit['assessment_id'])))
    primary = audit['primary_source_id']
    if (json_text(current) != audit['canonical_json'] or current['source_ids'] != pair
            or not current['active'] or current['primary_source_id'] != primary
            or current['revision'] != decision_id):
        raise MatchError('Automatic group changed; review it and use explicit manual unlink '
                         'and primary selection instead')
    nonce = db.execute('SELECT nonce FROM match_review_identity WHERE id=1').fetchone()[0]
    token = _digest(['auto-undo-v1', nonce, decision_id, current])
    if apply is None:
        return dict(**original, source_ids=pair, primary_source_id=primary, preview_token=token)
    if not compare_digest(apply, token):
        raise MatchError('Automatic undo preview is stale')
    nonprimary, = (source for source in pair if source != primary)
    receipts = []
    for source in (nonprimary, primary):
        proposal, guard, _, _ = _lifecycle_preview(db, 'unlink', source, None)
        reviewed = dict(action='unlink', subject_id=source, option_source_id=None, **proposal)
        unlink_token = _digest(['auto-undo-unlink-v1', token, reviewed, guard])
        _, receipt = _apply(db, reviewed, (), None, unlink_token)
        receipts.append(receipt)
    db.execute('INSERT INTO auto_link_undos VALUES (?,?,?,?,?,?)',
               (decision_id, *receipts, *pair, token))
    return dict(**original, status='undone', replayed=False, unlink_decision_ids=receipts)
