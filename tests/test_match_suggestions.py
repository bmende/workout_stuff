import json
import sqlite3
from datetime import datetime, timedelta

import pytest
from _evidence_support import START, snapshot, stream
from _evidence_support import retained_fit as retained_fit
from _evidence_support import store as store

from coaching import storage
from coaching.cli import main
from coaching.evidence_service import _save, build_evidence
from coaching.match_output import listing, show
from coaching.match_rules import compare
from coaching.match_service import MatchError, _metadata, assess
from coaching.normalized_evidence import normalize_fit

SECRET = "synthetic-hidden\x1b[31m-title"


def strava(store, *, fresh=False, source=None):
    meta = dict(id=123, sport_type="Ride", start_date=START, elapsed_time=120,
                moving_time=120, distance=600, trainer=False, name=SECRET if fresh else "synthetic")
    if source is None:
        source = store.upsert_source("strava", "123", meta, sport="Ride", started_at_utc=START,
                                     distance_m=600)
    streams = {"time": stream(list(range(121))), "moving": stream([True] * 121),
               "distance": stream([5 * i for i in range(121)]), "heartrate": stream([120] * 121)}
    exact = snapshot(store, source, meta, meta, streams)
    return source, build_evidence(store, source, strava_snapshot_id=exact).id


def coro(store, tag, *, different=False, subtype="road", malformed=False,
         timer=120, elapsed=120, end_pause=0, sport="cycling", trace=True):
    label = f"synthetic-coro-{tag}"
    source = store.upsert_source("coros", label, {"labelId": label, "sportType": 2}, sport="2")
    start = datetime.fromisoformat(START)
    end = start + timedelta(seconds=120)
    records = [dict(timestamp=start + timedelta(seconds=i), heart_rate=160 if different else 120,
                    distance=(2 * i if i <= 60 else 120 + 8 * (i - 60)) if different else 5 * i)
               for i in range(121)]
    session = dict(start_time=start, timestamp=end, sport=sport, sub_sport=subtype,
                   total_elapsed_time=elapsed, total_timer_time=timer, total_distance=600)
    stop = end - timedelta(seconds=end_pause)
    events = [dict(timestamp=t, event="timer", event_type=kind)
              for t, kind in ((start, "start"), (stop, "stop_all"))]
    evidence = normalize_fit([session], records if trace else [], events)
    with store.connection() as db:
        digest = f"{source:064x}"
        db.execute("""INSERT INTO original_files
                      VALUES (?, NULL, 'coros_provided_fit', ?, ?, 't', 1)""",
                   (digest, f"raw/{digest}.fit", START))
        db.execute("""INSERT INTO live_fit_acquisitions VALUES
                      (?, ?, ?, ?, '2', ?, 't', 'downloadActivityFitFiles', 'blob', ?, 'fixture')
                   """,
                   (source, source, digest, label, START, digest))
        db.execute("INSERT INTO live_fit_source_file_relations VALUES (?, ?, ?)",
                   (source, digest, source))
        if db.execute('SELECT 1 FROM schema_migrations WHERE version=13').fetchone():
            db.execute('INSERT INTO live_fit_current VALUES (?, ?, NULL)', (source, digest))
        if malformed:
            evidence["matching"]["hr_series_bpm"] = [SECRET]
        _save(db, source, "coros_fit_acquisition_id", source, "fixture", evidence, {})
    return source


def results(store, source, **kwargs):
    run = assess(store, source, **kwargs)
    return {row["candidate_id"]: show(store, row["id"]) for row in run["assessments"]}


def test_detailed_evidence_distinguishes_similar_summaries(store):
    source, _ = strava(store)
    agree, disagree = coro(store, "match"), coro(store, "different", different=True)
    found = results(store, source)
    assert found[agree]["confidence"] == "high"
    assert found[agree]["coverage"]["heart_rate"]["compared_seconds"] == 120
    assert found[disagree]["eligibility"] == "ineligible"
    assert found[disagree]["contradictions"] == ["conflicting_distance_progression",
                                                 "conflicting_heart_rate"]
    assert found[agree]["residuals"] == found[disagree]["residuals"]


def test_missing_evidence_is_not_contradiction(store):
    source, _ = strava(store)
    sparse = store.upsert_source("coros", "synthetic-sparse", {}, sport="2", started_at_utc=START)
    store.upsert_source("coros", "synthetic-unanchored", {}, sport="2")
    found = results(store, source)
    assert set(found) == {sparse}
    result = found[sparse]
    assert result["provisional"] and result["confidence"] == "low"
    assert result["contradictions"] == [] and result["residuals"]["elapsed_s"] is None
    assert result["candidate_normalized_id"] is None and result["candidate_summary_id"]


def test_multiple_strong_candidates_remain_ambiguous(store):
    source, _ = strava(store)
    coro(store, "match-1")
    coro(store, "match-2")
    found = results(store, source)
    assert len(found) == 2
    assert all(row["ambiguity"] == "multiple_plausible" and row["confidence"] == "medium"
               for row in found.values())


def test_candidate_cap_reports_unassessed_competitors(store):
    source, _ = strava(store)
    coro(store, "match-1")
    coro(store, "match-2")
    found = results(store, source, limit=1)
    row, = found.values()
    assert row["ambiguity"] == "not_fully_assessed"
    assert row["candidate_cap_reached"] and row["unassessed_competitors"]
    assert row["confidence"] != "high"


def test_outdoor_virtual_and_unknown_subtypes_have_explicit_eligibility(store):
    source, _ = strava(store)
    virtual = coro(store, "virtual", subtype="virtual_activity")
    unknown = coro(store, "unknown", subtype="generic")
    found = results(store, source)
    assert found[virtual]["contradictions"] == ["different_sport_subtypes"]
    assert found[unknown]["eligibility"] == "eligible" and "unknown_subtype" in (
        found[unknown]["limitations"])
    assert found[unknown]["confidence"] == "high"


def test_canonical_conflicts_and_resolved_without_mutation(store):
    a, _ = strava(store)
    b, c = coro(store, "linked"), coro(store, "other")
    first, second = (store.create_activity("cycling", START, 600) for _ in range(2))
    with store.connection() as db:
        db.executemany("INSERT INTO source_links VALUES (?, ?, ?)",
                       [(b, first, START), (c, second, START)])
    assert results(store, a)[b]["eligibility"] == "eligible"
    with store.connection() as db:
        db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (a, first, START))
    found = results(store, a)
    assert found[b]["eligibility"] == "already_resolved"
    assert "different_canonical_groups" in found[c]["contradictions"]
    assert found[c]["eligibility"] == "ineligible"
    with store.connection() as db:
        assert db.execute("SELECT COUNT(*) FROM source_links").fetchone()[0] == 3


def test_linked_pair_with_conflicting_evidence_stays_low(store):
    source, _ = strava(store)
    conflicting = coro(store, "conflicting", different=True)
    activity = store.create_activity("cycling", START, 600)
    with store.connection() as db:
        db.executemany("INSERT INTO source_links VALUES (?, ?, ?)",
                       [(source, activity, START), (conflicting, activity, START)])
    result = results(store, source)[conflicting]
    assert result["eligibility"] == "already_resolved"
    assert result["support"] == ["close_utc_bounds"]
    assert result["contradictions"] == [
        "conflicting_distance_progression", "conflicting_heart_rate",
    ]
    assert result["confidence"] == "low" and result["plausible_count"] == 0


def test_versions_idempotence_irrelevant_refresh_and_append_only(store):
    source, first = strava(store)
    opponent = coro(store, "match")
    one = results(store, source)[opponent]
    assert results(store, source)[opponent]["id"] == one["id"]
    _, second = strava(store, fresh=True, source=source)
    two = results(store, source)[opponent]
    assert one["source_normalized_id"] == first != second == two["source_normalized_id"]
    assert one["id"] != two["id"]
    with store.connection() as db:
        rows = db.execute("SELECT source_fingerprint FROM match_assessments").fetchall()
        assert len(rows) == 2 and rows[0][0] == rows[1][0]
        for statement in ("UPDATE match_assessments SET result_json='{}'",
                          "DELETE FROM match_assessments",
                          "INSERT OR REPLACE INTO match_assessments "
                          "SELECT * FROM match_assessments"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(statement)
    assert listing(store, limit=1)["next_before"] == two["id"]
    assert listing(store, before=two["id"])["assessments"][0]["id"] == one["id"]


def test_limits_malformed_input_and_match_cli_redacts_private_output(store, capsys):
    source, _ = strava(store, fresh=True)
    candidate = coro(store, "malformed", malformed=True)
    promote_summary(store, candidate, "coros", "synthetic-coro-malformed", started_at_utc=START)
    for limit in (True, 0, 17, 2**64):
        with pytest.raises(MatchError):
            assess(store, source, limit=limit)
    assert store.path.name == "test.db"
    cli_dir = store.path.parent
    store.path.rename(cli_dir / "coaching.sqlite3")
    args = ["--data-dir", str(cli_dir), "matches"]
    assert main([*args, "assess", str(source)]) == 0
    outcome = json.loads(capsys.readouterr().out)
    assert main([*args, "show", str(outcome["assessments"][0]["id"]), "--json"]) == 0
    capture = capsys.readouterr()
    assert "hidden" not in capture.out + capture.err and "synthetic-coro" not in capture.out
    result = json.loads(capture.out)
    assert result["candidate_id"] == candidate and result["candidate_normalized_id"]
    assert "candidate_normalized_evidence_unusable" in result["limitations"]
    for rejected in (["show", SECRET], [SECRET], ["list", "--extra", SECRET]):
        with pytest.raises(SystemExit):
            main([*args, *rejected])
        assert "hidden" not in capsys.readouterr().err


def test_alignment_excludes_pauses_and_mismatched_series_and_preserves_offset():
    a = _metadata(start=0, end=130, elapsed=130, timer=90, distance=300)
    b = _metadata(start=0, end=130, elapsed=130, timer=90, distance=300)
    for data, first in ((a, 0), (b, 10)):
        times = [i for i in range(first, 131) if not 70 < i < 90]
        data.update(time_s=times, state_intervals=[[0, 40, "active"], [40, 60, "paused"],
                    [60, 110, "active"], [110, 130, "unknown"]],
                    distance_series_m=[2*i for i in times],
                    hr_series_bpm=[180 if 40 < i < 60 else 120 for i in times])
    report = compare(a, b, (None, None))
    assert report["coverage"]["heart_rate"]["compared_seconds"] == 60
    assert report["coverage"]["heart_rate"]["denominator_seconds"] == 110
    assert report["coverage"]["heart_rate"]["median_abs_residual"] == 0
    b["start"], b["end"] = 30, 160
    shifted = compare(a, b, (None, None))
    assert shifted["residuals"]["utc_start_s"] == 30
    assert shifted["coverage"]["heart_rate"]["compared_seconds"] < 60


def test_schema_9_upgrade_preserves_exact_inputs(tmp_path, monkeypatch):
    instance = storage.Store(tmp_path / "test.db")
    with monkeypatch.context() as old:
        old.setattr(storage, "SCHEMA_VERSION", 9)
        instance.migrate()
        source, normalized = strava(instance)
        candidate = coro(instance, "migration")
        instance.upsert_source("coros", "synthetic-invalid-start", {}, started_at_utc="now")
    instance.migrate()
    match = results(instance, source)[candidate]
    assert match["source_normalized_id"] == normalized
    assert match["confidence"] == "high"


def test_reverse_competitor_prevents_unique_high(store):
    source, _ = strava(store)
    candidate = coro(store, "match")
    store.upsert_source("strava", "456", {}, sport="Ride", started_at_utc=START)
    row = results(store, source)[candidate]
    assert row["ambiguity"] == "not_fully_assessed"
    assert row["unassessed_competitors"] and row["confidence"] != "high"


def promote_summary(store, source, provider, label, **inputs):
    return store.record_acquisition(
        source, "summary", {"synthetic": True}, matching_inputs=inputs,
        parser_version="test", normalizer_version="test", promote=True,
        coros_identity=(label, 2) if provider == "coros" else None,
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_promoted_summary_start_is_discovered_despite_stale_projection(store, reverse):
    source, _ = strava(store)
    candidate = coro(store, "match")
    provider = "strava" if reverse else "coros"
    label = "456" if reverse else "synthetic-coro-promoted"
    projected = "2020-01-01T00:00:00+00:00"
    competitor = store.upsert_source(provider, label, {}, started_at_utc=projected,
                                     sport="Ride" if reverse else "2")
    promoted = promote_summary(store, competitor, provider, label, started_at_utc=START)
    assert promoted.status == "success"
    with store.connection() as db:
        assert db.execute("SELECT started_at_utc FROM source_records WHERE id=?",
                          (competitor,)).fetchone()[0] == projected
    found = results(store, source)
    assert found[candidate]["confidence"] != "high"
    if reverse:
        assert found[candidate]["ambiguity"] == "not_fully_assessed"
        assert found[candidate]["unassessed_competitors"]
    else:
        assert found[candidate]["ambiguity"] == "multiple_plausible"
        assert found[competitor]["candidate_summary_id"] == promoted.acquisition_id


@pytest.mark.parametrize(("subtype", "expected"), [
    ("virtual", "virtual"), ("outdoor", "outdoor"), ("e_bike", "ebike"), (None, "unknown"),
])
def test_explicit_projected_subtype_preserved(store, subtype, expected):
    source = store.upsert_source("strava", "123", {})
    candidate = coro(store, "outdoor")
    promote_summary(store, source, "strava", "123", started_at_utc=START,
                    sport="Ride", sport_subtype=subtype)
    row = results(store, source)[candidate]
    assert row["subtypes"] == [expected, "outdoor"]
    assert ("different_sport_subtypes" in row["contradictions"]) == (
        expected in ("virtual", "ebike"))
    assert row["eligibility"] == ("ineligible" if expected in ("virtual", "ebike") else "eligible")


@pytest.mark.parametrize("side", ["source", "candidate"])
def test_match_summary_foreign_key_rejects_quarantined_evidence(store, side):
    strava_id = store.upsert_source("strava", "123", {})
    label = "synthetic-coro-quarantine"
    coro_id = store.upsert_source("coros", label, {}, sport="2")
    bad = promote_summary(store, coro_id, "coros", "synthetic-mismatched-label",
                          started_at_utc=START)
    good = promote_summary(store, coro_id, "coros", label, started_at_utc=START)
    assert bad.status == "quarantined" and good.status == "success"
    ids = (coro_id, strava_id) if side == "source" else (strava_id, coro_id)
    digest = "0" * 64
    with store.connection() as db:
        def insert(ref):
            db.execute(f"""INSERT INTO match_assessments
                       (source_id,candidate_id,{side}_summary_id,source_fingerprint,
                        candidate_fingerprint,rules_version,assessment_key,result_json)
                       VALUES (?, ?, ?, ?, ?, 'test', ?, '{{}}')""",
                       (*ids, ref, digest, digest, digest))

        with pytest.raises(sqlite3.IntegrityError, match="invalid or duplicate match assessment"):
            insert(bad.acquisition_id)
        insert(good.acquisition_id)


def test_summary_index_overflow_does_not_claim_unique_high(store):
    source, _ = strava(store)
    candidate = coro(store, "match")
    old_start = "2024-12-31T23:59:59+00:00"
    for i in range(33):
        label = str(1000 + i)
        other = store.upsert_source("strava", label, {}, started_at_utc=old_start)
        promote_summary(store, other, "strava", label, started_at_utc=None)
    found = results(store, source)
    assert set(found) == {candidate}
    assert found[candidate]["candidate_cap_reached"]
    assert found[candidate]["confidence"] != "high"


def test_unsupported_latest_normalization_masks_supported_row(store):
    source, _ = strava(store)
    candidate = coro(store, "match")
    promote_summary(store, candidate, "coros", "synthetic-coro-match", started_at_utc=START)
    with store.connection() as db:
        rejected_ref = db.execute("""INSERT INTO normalized_evidence_versions
             (source_id, coros_fit_acquisition_id, parser_version, rules_version,
              matching_fingerprint, evidence_json, context_json)
             SELECT source_id, coros_fit_acquisition_id, parser_version, 'unsupported',
                    matching_fingerprint, evidence_json, context_json
             FROM normalized_evidence_versions WHERE source_id=? RETURNING id""",
             (candidate,)).fetchone()[0]
    row = results(store, source)[candidate]
    assert row["candidate_normalized_id"] == rejected_ref
    assert row["candidate_summary_id"] and row["provisional"]
    assert "candidate_normalized_evidence_unusable" in row["limitations"]


def test_retained_fit_through_local_cli(store, retained_fit, capsys):
    source, label, target, _ = retained_fit
    store.path.rename(store.path.parent / "coaching.sqlite3")
    assert main(["--data-dir", str(store.path.parent), "evidence", "buildlocal", str(source),
                 "--coros-fit-acquisition", "1"]) == 0
    out = capsys.readouterr().out
    assert json.loads(out)["source_id"] == source
    assert label not in out and target.name not in out
