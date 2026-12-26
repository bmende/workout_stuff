import json
import sqlite3
import subprocess
import sys

import pytest
from _evidence_support import START, snapshot, stream
from _evidence_support import store as store
from test_match_suggestions import SECRET, coro, promote_summary, strava

from coaching import match_service, storage
from coaching.cli import main
from coaching.evidence_service import build_evidence
from coaching.live_fit import LiveFitError
from coaching.match_decisions import review
from coaching.match_output import listing, show
from coaching.match_service import MatchError, assess
from coaching.storage import Store


def assessment(store, source, candidate):
    return next(item["id"] for item in assess(store, source)["assessments"]
                if item["candidate_id"] == candidate)


@pytest.fixture
def pair(store):
    source, _ = strava(store)
    candidate = coro(store, "match")
    return source, candidate, assessment(store, source, candidate)


def execute(store, action, subject, option=None):
    preview = review(store, action, subject, option=option)
    return review(store, action, subject, option=option, apply=preview["preview_token"])


def count(store, table):
    with store.connection() as db:
        return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def refresh(store, source, *, distance=600, hr=120):
    meta = dict(id=123, sport_type="Ride", start_date=START, elapsed_time=120,
                moving_time=120, distance=distance, trainer=False, name=SECRET)
    streams = dict(time=stream(list(range(121))), moving=stream([True] * 121),
                   distance=stream([5 * i for i in range(121)]),
                   heartrate=stream([hr] * 121), watts=stream([240] * 121),
                   latlng=stream([[1.25, 2.5]] * 121))
    exact = snapshot(store, source, meta, meta, streams)
    build_evidence(store, source, strava_snapshot_id=exact)


def test_identical_or_irrelevant_refresh_keeps_rejection(store, pair):
    source, candidate, ident = pair
    token = review(store, "reject", ident)["preview_token"]
    strava(store, source=source)
    refresh(store, source)
    assert review(store, "reject", ident)["preview_token"] == token
    rejected = review(store, "reject", ident, apply=token)
    assert review(store, "reject", ident, apply=token)["replayed"]
    for current in (assessment(store, source, candidate), assessment(store, candidate, source)):
        decision = show(store, current)["decision"]
        assert decision["status"] == "rejected"
        assert decision["prior_rejection_id"] == rejected["decision_id"]
        with pytest.raises(MatchError, match="already rejected"):
            review(store, "confirm", current)
    assert listing(store)["assessments"][0]["decision"]["status"] == "rejected"
    assert count(store, "match_decisions") == 1
    assert count(store, "source_links") == 0
    for statement in (
        "UPDATE match_decisions SET reviewed_json='{}'",
        "DELETE FROM match_decisions",
        "INSERT OR REPLACE INTO match_decisions SELECT * FROM match_decisions",
    ):
        with store.connection() as db, pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute(statement)


def test_meaningful_evidence_change_reassesses_rejection(store, pair):
    source, candidate, ident = pair
    execute(store, "reject", ident)
    refresh(store, source, distance=620)
    assert show(store, ident)["decision"]["status"] == "reassessment_required"
    current = assessment(store, source, candidate)
    assert show(store, current)["decision"]["status"] == "reopened_evidence_changed"
    assert review(store, "confirm", current)["reopened_evidence_changed"]
    assert count(store, "source_links") == 0


@pytest.mark.parametrize("old_version", ["local-match-v1", "local-match-v2"])
def test_rules_only_reassessment_preserves_visible_rejection(store, monkeypatch, old_version):
    source, _ = strava(store)
    candidate = coro(store, "match")
    with monkeypatch.context() as old:
        old.setattr(match_service, "RULES_VERSION", old_version)
        ident = assessment(store, source, candidate)
        token = review(store, "confirm", ident)["preview_token"]
    assert show(store, ident)["decision"]["status"] == "reassessment_required"
    with pytest.raises(MatchError, match="stale"):
        review(store, "confirm", ident, apply=token)
    with monkeypatch.context() as old:
        old.setattr(match_service, "RULES_VERSION", old_version)
        receipt = execute(store, "reject", ident)
    query = 'SELECT * FROM match_assessments WHERE id=?'
    with store.connection() as db:
        before = tuple(db.execute(query, (ident,)).fetchone())
    current = assessment(store, source, candidate)
    assert current != ident
    for item, version in ((ident, old_version), (current, "local-match-v3")):
        view = show(store, item)
        assert view["rules_version"] == version
        assert view["decision"]["status"] == "rejected"
        assert view["decision"]["prior_rejection_id"] == receipt["decision_id"]
    with store.connection() as db:
        assert tuple(db.execute(query, (ident,)).fetchone()) == before
    assert count(store, "source_links") == 0


@pytest.mark.parametrize("action", ["confirm", "reject"])
@pytest.mark.parametrize("change", ["evidence", "rules", "links", "values", "proposal"])
def test_confirm_apply_rejects_stale_preview(store, pair, monkeypatch, change, action):
    source, candidate, ident = pair
    activity = store.create_activity("outdoor_ride", START, 600)
    if change == "values":
        with store.connection() as db:
            db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (candidate, activity, START))
        ident = assessment(store, source, candidate)
    token = review(store, action, ident)["preview_token"]
    if change == "evidence":
        refresh(store, source, distance=620)
    elif change == "rules":
        monkeypatch.setattr(match_service, "RULES_VERSION", "local-match-future")
    elif change == "links":
        with store.connection() as db:
            db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (source, activity, START))
    elif change == "values":
        with store.connection() as db:
            db.execute("UPDATE activities SET distance_m=700 WHERE id=?", (activity,))
    elif action == "confirm":
        from coaching import match_decisions

        monkeypatch.setattr(match_decisions, "_quality", lambda item, source: source)
    else:
        other_token = review(store, "confirm", ident)["preview_token"]
        assert other_token != token
        token = other_token
    with pytest.raises(MatchError, match="stale"):
        review(store, action, ident, apply=token)
    assert count(store, "activities") == 1 and count(store, "match_decisions") == 0


def test_confirm_failure_rolls_back_canonical_creation(store, pair):
    _, candidate, ident = pair
    token = review(store, "confirm", ident)["preview_token"]
    with store.connection() as db:
        db.execute(f"""CREATE TRIGGER fixture_failure BEFORE INSERT ON source_links
                    WHEN NEW.source_record_id={candidate}
                    BEGIN SELECT RAISE(ABORT,'fixture'); END""")
    with pytest.raises(LiveFitError, match="storage or retained identity"):
        review(store, "confirm", ident, apply=token)
    for table in ("activities", "canonical_lifecycle", "source_links", "match_decisions"):
        assert count(store, table) == 0


def test_two_writers_cannot_reassign_source(store, pair):
    source, candidate, ident = pair
    other = coro(store, "other")
    competitor = assessment(store, source, other)
    tokens = [review(store, "confirm", n)["preview_token"] for n in (ident, competitor)]
    code = ("from pathlib import Path; from coaching.storage import Store; "
            "from coaching.match_decisions import review; import sys; "
            "review(Store(Path(sys.argv[1])), 'confirm', int(sys.argv[2]), apply=sys.argv[3])")
    procs = [subprocess.Popen([sys.executable, "-c", code, str(store.path), str(n), token],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
             for n, token in zip((ident, competitor), tokens, strict=True)]
    for proc in procs:
        proc.communicate(timeout=10)
    assert sorted(proc.returncode for proc in procs) == [0, 1]
    assert count(store, "activities") == 1 and count(store, "source_links") == 2
    winner, loser = (ident, competitor) if procs[0].returncode == 0 else (competitor, ident)
    winning_token = tokens[0] if winner == ident else tokens[1]
    winning_source = candidate if winner == ident else other
    replay = review(store, "confirm", winner, apply=winning_token)
    assert replay["replayed"]
    with pytest.raises(MatchError, match="different decision"):
        review(store, "confirm", loser, apply=winning_token)
    execute(store, "unlink", winning_source)
    execute(store, "confirm", assessment(store, source, other if winner == ident else candidate))
    with pytest.raises(MatchError, match="original associations"):
        review(store, "confirm", winner, apply=winning_token)


def test_linked_to_unlinked_attachment_preserves_primary_and_values(store, pair):
    source, candidate, ident = pair
    first = review(store, "confirm", ident)
    assert first["canonical_after"]["primary_source_id"] == source
    override = review(store, "confirm", ident, option=candidate)
    assert override["canonical_after"]["primary_source_id"] == candidate
    with pytest.raises(MatchError, match="stale"):
        review(store, "confirm", ident, apply=override["preview_token"])
    activity = execute(store, "confirm", ident, option=candidate)["activity_id"]
    other = coro(store, "other")
    attach = assessment(store, source, other)
    before = review(store, "confirm", attach)["canonical_after"]
    assert before["primary_source_id"] == candidate and before["values"]["distance_m"] == 600
    refresh(store, source, distance=630)
    changed = assessment(store, source, other)
    attach = review(store, "confirm", changed)
    assert attach["canonical_after"]["values"] == before["values"]
    assert attach["canonical_after"]["provenance"] == before["provenance"]
    assert execute(store, "confirm", changed)["activity_id"] == activity
    assert count(store, "activities") == 1
    primary = review(store, "primary", activity, option=source)
    assert primary["canonical_after"]["values"]["distance_m"] == 630
    execute(store, "primary", activity, source)
    after = review(store, "unlink", candidate)["canonical_after"]
    assert after["primary_source_id"] == source and after["values"]["distance_m"] == 630


def test_primary_unlink_requires_explicit_replacement(store, pair):
    source, candidate, ident = pair
    execute(store, "confirm", ident)
    with pytest.raises(MatchError, match="explicit replacement"):
        review(store, "unlink", source)
    proposal = review(store, "unlink", source, option=candidate)
    assert proposal["canonical_after"]["primary_source_id"] == candidate
    assert proposal["canonical_after"]["provenance"]["distance_m"]["source_id"] == candidate
    with pytest.raises(MatchError):
        review(store, "unlink", source, apply=proposal["preview_token"])
    execute(store, "unlink", source, candidate)
    assert count(store, "source_links") == 1


def test_unlink_refuses_wrong_target_and_never_linked_source(store, pair):
    source, candidate, ident = pair
    activity = execute(store, "confirm", ident, option=source)["activity_id"]
    other_activity = store.create_activity("run", None, None)
    other = store.upsert_source("coros", "synthetic-other-canonical", {})
    never_linked = store.upsert_source("coros", "synthetic-never-linked", {})
    with store.connection() as db:
        db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (other, other_activity, START))

    preview = review(store, "unlink", candidate)
    assert preview["canonical_after"]["activity_id"] == activity
    token = preview["preview_token"]
    with pytest.raises(MatchError, match="stale"):
        review(store, "unlink", other, apply=token)
    with pytest.raises(MatchError, match="remaining linked source"):
        review(store, "unlink", source, option=other)
    for apply in (None, token):
        with pytest.raises(MatchError, match="not linked"):
            review(store, "unlink", never_linked, apply=apply)

    assert review(store, "unlink", candidate) == preview
    assert count(store, "match_decisions") == 1
    with store.connection() as db:
        assert dict(db.execute("SELECT source_record_id, activity_id FROM source_links")) == {
            source: activity, candidate: activity, other: other_activity}


def test_unlink_rejects_stale_replacement_values(store, pair):
    source, candidate, ident = pair
    execute(store, "confirm", ident, option=candidate)
    preview = review(store, "unlink", candidate, option=source)
    refresh(store, source, distance=620)
    with pytest.raises(MatchError, match="stale"):
        review(store, "unlink", candidate, option=source, apply=preview["preview_token"])
    assert count(store, "source_links") == 2 and count(store, "match_decisions") == 1
    current = review(store, "unlink", candidate, option=source)
    assert current["canonical_after"]["values"]["distance_m"] == 620
    review(store, "unlink", candidate, option=source, apply=current["preview_token"])
    assert store.sport_totals()["outdoor_ride"]["distance_m"] == 620


def test_last_unlink_preserves_history_not_totals(store, pair):
    source, candidate, ident = pair
    execute(store, "confirm", ident)
    execute(store, "unlink", candidate)
    assert store.sport_totals()["outdoor_ride"]["count"] == 1
    assert not review(store, "unlink", source)["canonical_after"]["active"]
    execute(store, "unlink", source)
    assert store.sport_totals() == {}
    assert count(store, "activities") == 1 and count(store, "match_decisions") == 3
    assert count(store, "source_records") == 2 and count(store, "original_files") == 1


def test_linked_sources_count_once_with_unknown_distance_reported(store):
    source, candidate = (store.upsert_source(p, ext, {}, started_at_utc=START)
                         for p, ext in (("strava", "123"), ("coros", "synthetic-sparse")))
    for provider, local, external in (("strava", source, "123"),
                                      ("coros", candidate, "synthetic-sparse")):
        promote_summary(store, local, provider, external, started_at_utc=START)
    execute(store, "confirm", assessment(store, source, candidate))
    assert store.sport_totals() == {
        "unknown": {"count": 1, "distance_m": None, "unknown_distance_count": 1}}
    store.create_activity("unknown", None, 0)
    assert store.sport_totals()["unknown"] == {
        "count": 2, "distance_m": 0, "unknown_distance_count": 1}


def test_standalone_canonical_keeps_counting_status(tmp_path, monkeypatch):
    store = Store(tmp_path / "legacy.sqlite3")
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 10)
        store.migrate()
        source, _ = strava(store)
        activity = store.create_activity("outdoor_ride", START, 42)
        with store.connection() as db:
            db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (source, activity, START))
    store.migrate()
    preview = review(store, "unlink", source)
    assert preview["canonical_after"]["active"]
    assert preview["canonical_after"]["primary_source_id"] is None
    execute(store, "unlink", source)
    assert store.sport_totals()["outdoor_ride"]["distance_m"] == 42


def test_cli_preview_does_not_mutate_and_apply_cannot_join_canonicals(store, pair, capsys):
    source, candidate, ident = pair
    path = store.path.parent / "coaching.sqlite3"
    store.path.rename(path)
    store = Store(path)
    args = ["--data-dir", str(path.parent), "matches", "confirm", str(ident), "--json"]
    assert main(args) == 0
    token = json.loads(capsys.readouterr().out)["preview_token"]
    assert count(store, "activities") == 0 and count(store, "source_links") == 0
    for member in (source, candidate):
        activity = store.create_activity("outdoor_ride", START, 600)
        with store.connection() as db:
            db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (member, activity, START))
    assert main([*args, "--apply", token]) == 1
    assert "stale" in capsys.readouterr().err
    blocked = assessment(store, source, candidate)
    with pytest.raises(MatchError, match="Hard conflicts"):
        review(store, "confirm", blocked, option=source)
    assert count(store, "match_decisions") == 0 and count(store, "activities") == 2


def test_match_cli_apply_and_replay(store, pair, capsys):
    _, primary, ident = pair
    path = store.path.parent / "coaching.sqlite3"
    store.path.rename(path)
    store = Store(path)
    cmd = ["--data-dir", str(path.parent), "matches", "confirm", str(ident),
           "--primary", str(primary), "--json"]
    assert main(cmd) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["canonical_after"]["primary_source_id"] == primary
    assert count(store, "match_decisions") == 0
    for replayed in (False, True):
        assert main([*cmd, "--apply", preview["preview_token"]]) == 0
        receipt = json.loads(capsys.readouterr().out)
        assert receipt["replayed"] is replayed
        assert count(store, "match_decisions") == 1 and count(store, "activities") == 1


def test_resolved_reassessment_preserves_confidence_without_appending_decisions(store, pair):
    source, candidate, ident = pair
    before = show(store, ident)
    assert before["eligibility"] == "eligible" and before["confidence"] == "high"
    token = review(store, "confirm", ident)["preview_token"]
    receipt = review(store, "confirm", ident, apply=token)
    for current in (assessment(store, source, candidate), assessment(store, candidate, source)):
        view = show(store, current)
        assert view["decision"]["status"] == "already_resolved"
        assert view["confidence"] == "high" and view["plausible_count"] == 0
        for apply in (None, "0" * 64):
            with pytest.raises(MatchError, match="already resolved"):
                review(store, "confirm", current, apply=apply)
    assert review(store, "confirm", ident, apply=token) == dict(receipt, replayed=True)
    assert count(store, "match_decisions") == 1


@pytest.mark.parametrize("change", ["provenance", "membership"])
def test_attachment_preview_guards_frozen_provenance_and_all_members(store, pair, change):
    source, candidate, ident = pair
    activity = execute(store, "confirm", ident)["activity_id"]
    attaching = coro(store, "attaching")
    ident = assessment(store, source, attaching)
    token = review(store, "confirm", ident)["preview_token"]
    with store.connection() as db:
        if change == "provenance":
            db.execute("UPDATE canonical_lifecycle SET provenance_json=json_set(provenance_json, "
                       "'$.distance_m.matching_fingerprint', ?) WHERE activity_id=?",
                       ("a" * 64, activity))
        else:
            third = store.upsert_source("coros", "synthetic-third", {}, connection=db)
            db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (third, activity, START))
    with pytest.raises(MatchError, match="stale"):
        review(store, "confirm", ident, apply=token)
    assert count(store, "match_decisions") == 1
    with store.connection() as db:
        assert db.execute("SELECT activity_id FROM source_links WHERE source_record_id=?",
                          (candidate,)).fetchone()[0] == activity
        assert db.execute("SELECT 1 FROM source_links WHERE source_record_id=?",
                          (attaching,)).fetchone() is None


def test_apply_recomputes_current_hard_conflicts(store, pair, monkeypatch):
    _, _, ident = pair
    token = review(store, "confirm", ident)["preview_token"]
    compare = match_service.compare

    def conflict(*args):
        return dict(compare(*args), contradictions=["different_sports"], eligibility="ineligible")

    monkeypatch.setattr(match_service, "compare", conflict)
    with pytest.raises(MatchError, match="Hard conflicts"):
        review(store, "confirm", ident, apply=token)
    assert count(store, "activities") == count(store, "match_decisions") == 0


@pytest.mark.parametrize("action", ["unlink", "primary"])
def test_lifecycle_receipt_failure_rolls_back_changes(store, pair, action):
    source, candidate, ident = pair
    activity = execute(store, "confirm", ident, option=candidate)["activity_id"]
    refresh(store, source, distance=620)
    subject = candidate if action == "unlink" else activity
    preview = review(store, action, subject, option=source)
    with store.connection() as db:
        db.execute("""CREATE TRIGGER fixture_receipt_failure BEFORE INSERT ON match_decisions
                    BEGIN SELECT RAISE(ABORT,'fixture'); END""")
    with pytest.raises(LiveFitError):
        review(store, action, subject, option=source, apply=preview["preview_token"])
    assert review(store, action, subject, option=source) == preview
    assert count(store, "source_links") == 2 and count(store, "match_decisions") == 1
    assert store.sport_totals()["outdoor_ride"]["distance_m"] == 600


def test_return_to_rejected_evidence_restores_rejection(store, pair):
    source, candidate, ident = pair
    first = execute(store, "reject", ident)["decision_id"]
    refresh(store, source, distance=620)
    second = execute(store, "reject", assessment(store, source, candidate))["decision_id"]
    assert first != second
    refresh(store, source)
    current = assessment(store, candidate, source)
    status = show(store, current)["decision"]
    assert status["status"] == "rejected" and status["prior_rejection_id"] == first
    with pytest.raises(MatchError, match="already rejected"):
        review(store, "confirm", current)


def test_match_cli_escapes_terminal_controls(store, pair, capsys):
    source, _, ident = pair
    refresh(store, source)
    path = store.path.parent / "coaching.sqlite3"
    store.path.rename(path)
    args = ["--data-dir", str(path.parent), "matches"]
    for action in ("confirm", "reject", "show"):
        assert main([*args, action, str(ident)]) == 0
        capture = capsys.readouterr()
        assert all(x not in capture.out + capture.err for x in ("hidden", "\x1b", str(path)))
    with pytest.raises(SystemExit):
        main([*args, "reject", str(ident), "--apply", SECRET])
    assert "hidden" not in capsys.readouterr().err
