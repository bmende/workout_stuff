import sqlite3

import pytest
from test_match_decisions import assessment, execute
from test_normalized_evidence import START

from coaching import storage
from coaching.match_decisions import review
from coaching.match_output import listing, show
from coaching.match_service import MatchError, _input, _save
from coaching.storage import Store

pytest_plugins = ("test_normalized_evidence",)


@pytest.fixture(params=[0, 1])
def db(store, request):
    with store.connection() as connection:
        connection.execute(f"PRAGMA recursive_triggers={request.param}")
        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        yield connection


def rejected(db, sql, args=(), *, match=None):
    with db:
        with pytest.raises(sqlite3.IntegrityError, match=match):
            db.execute(sql, args)


def test_link_update_aliases_cannot_reassign_even_with_replace(store, db):
    first = store.upsert_source("strava", "123", {})
    other = store.upsert_source("coros", "synthetic-other", {})
    third = store.upsert_source("coros", "synthetic-third", {})
    a, b = (store.create_activity("run", None, None) for _ in range(2))
    with db:
        db.executemany("INSERT INTO source_links VALUES (?, ?, ?)",
                       ((first, a, START), (third, b, START)))
    for verb in ("UPDATE", "UPDATE OR REPLACE"):
        for alias in ("source_record_id", "rowid", "_rowid_", "oid"):
            for target in (other, third):
                rejected(db, f"{verb} source_links SET {alias}=? WHERE source_record_id=?",
                         (target, first), match="cannot be reassigned")
        rejected(db, f"{verb} source_links SET activity_id=? WHERE source_record_id=?",
                 (b, first), match="cannot be reassigned")
    rejected(db, "INSERT OR REPLACE INTO source_links VALUES (?, ?, ?)", (first, b, START))
    assert dict(db.execute("SELECT source_record_id, activity_id FROM source_links")) == {
        first: a, third: b}
    assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_canonical_primary_membership_required_at_commit(store, db):
    a = store.upsert_source("strava", "123", {}, started_at_utc=START)
    b = store.upsert_source("coros", "synthetic-other", {}, started_at_utc=START)
    extra = store.upsert_source("coros", "synthetic-extra", {})
    activity = execute(store, "confirm", assessment(store, a, b), option=a)["activity_id"]
    wrong = store.create_activity("run", None, None)
    with db:
        db.execute("INSERT INTO source_links VALUES (?, ?, ?)", (extra, wrong, START))
    for sql, args in (
        ("UPDATE canonical_lifecycle SET primary_source_id=?", (extra,)),
        ("DELETE FROM source_links WHERE source_record_id=?", (a,)),
    ):
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            with db:
                db.execute(sql, args)
    rejected(db, "UPDATE canonical_lifecycle SET primary_source_id=-3")
    rejected(db, "UPDATE canonical_lifecycle SET primary_source_id=NULL")
    rejected(db, "UPDATE canonical_lifecycle SET active=0")
    rejected(db, "UPDATE canonical_lifecycle SET active=0, primary_source_id=NULL")
    rejected(db, "INSERT OR REPLACE INTO canonical_lifecycle "
             "VALUES (?, 'standalone', 1, NULL, '{}')", (activity,))
    execute(store, "unlink", a, b)
    execute(store, "unlink", b)
    state = db.execute("SELECT active, primary_source_id FROM canonical_lifecycle").fetchone()
    assert tuple(state) == (0, None)
    rejected(db, "INSERT INTO source_links VALUES (?, ?, ?)", (a, activity, START))
    assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_decision_sql_enforces_action_roles_and_evidence(store, db):
    a = store.upsert_source("strava", "123", {}, started_at_utc=START)
    b = store.upsert_source("coros", "synthetic-other", {}, started_at_utc=START)
    extra = store.upsert_source("coros", "synthetic-extra", {})
    ident = assessment(store, a, b)
    activity = store.create_activity("run", None, None)
    fp = db.execute("SELECT source_fingerprint || candidate_fingerprint FROM match_assessments "
                    "WHERE id=?", (ident,)).fetchone()[0]

    def insert(**overrides):
        fields = dict(action="reject", assessment_id=ident, pair_low=a, pair_high=b,
                      evidence_key=fp, subject_id=ident, activity_id=None, option_source_id=None,
                      preview_token="a" * 64, reviewed_json="{}", decided_at=START) | overrides
        rejected(db, f"INSERT INTO match_decisions({','.join(fields)}) "
                 f"VALUES ({','.join('?' for _ in fields)})", tuple(fields.values()))

    for fields in (
        dict(subject_id=-1), dict(subject_id=ident + 1), dict(assessment_id=None),
        dict(pair_low=None), dict(pair_low=-1), dict(pair_high=a), dict(pair_high=extra),
        dict(evidence_key=None), dict(evidence_key="0" * 128), dict(activity_id=activity),
        dict(option_source_id=a), dict(action="confirm", activity_id=activity),
        dict(action="confirm", activity_id=activity, option_source_id=extra),
        dict(action="unlink", activity_id=activity, subject_id=b),
    ):
        insert(**fields)
    lifecycle = dict(assessment_id=None, pair_low=None, pair_high=None, evidence_key=None,
                     activity_id=activity)
    for fields in (
        dict(action="unlink", subject_id=-9), dict(action="unlink", subject_id=999),
        dict(action="unlink", subject_id=b, option_source_id=b),
        dict(action="unlink", subject_id=b, option_source_id=extra),
        dict(action="primary", subject_id=activity),
        dict(action="primary", subject_id=activity, option_source_id=a),
    ):
        insert(**(lifecycle | fields))
    assert db.execute("SELECT count(*) FROM match_decisions").fetchone()[0] == 0


def test_legacy_negative_assessment_cannot_be_reviewed_or_written(tmp_path, monkeypatch, capsys):
    from coaching.cli import main

    store = Store(tmp_path / "coaching.sqlite3")
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 10)
        store.migrate()
    source = store.upsert_source("strava", "123", {}, started_at_utc=START)
    negative = -303
    with store.connection() as db:
        db.execute("""INSERT INTO source_records(id, provider, external_id, raw_json, fetched_at)
                      VALUES (?, 'coros', 'synthetic-legacy', '{}', ?)""", (negative, START))
        left, right = _input(db, source, "strava"), _input(db, negative, "coros")
        ident = _save(db, source, negative, left, right, dict(
            canonical_ids=[None, None], eligibility="eligible", confidence="low",
            ambiguity="not_fully_assessed", contradictions=[], provisional=True,
            candidate_cap_reached=False, unassessed_competitors=True))
    store.migrate()
    with store.connection() as db, pytest.raises(sqlite3.IntegrityError, match="source IDs"):
        _save(db, negative, source, right, left, {})
    for action in ("confirm", "reject"):
        for apply in (None, "0" * 64):
            with pytest.raises(MatchError, match="Invalid stored assessment source IDs"):
                review(store, action, ident, apply=apply)
    for read in (lambda: show(store, ident), lambda: listing(store)):
        with pytest.raises(MatchError, match="Invalid stored assessment source IDs"):
            read()
    args = ["--data-dir", str(tmp_path), "matches"]
    assert main([*args, 'list']) == 0  # Unpublished legacy rows aren't current suggestions.
    capsys.readouterr()
    for command in (["show", str(ident)], ["list", "--history"], ["confirm", str(ident)]):
        assert main([*args, *command]) == 1
        capture = capsys.readouterr()
        assert not capture.out and str(negative) not in capture.err
    with store.connection() as db:
        for table in ("activities", "source_links", "match_decisions"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
