import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict

import pytest
from test_storage_safety import minimal_fit

from coaching import acquisition_storage, legacy_fit, storage
from coaching.legacy_fit import verify_legacy_coros_fit_associations as verify
from coaching.locks import ProcessLocked, exclusive_lock

_BYTES = minimal_fit()
_SHA = hashlib.sha256(_BYTES).hexdigest()
_LABEL = "synthetic:private-label"
_KEY = f"coros:fit:{_LABEL}:100"


def _seed_v1(tmp_path, monkeypatch):
    store = storage.Store(tmp_path / "coaching.sqlite3")
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 1)
        store.migrate()
    raw = tmp_path / "raw"
    raw.mkdir(mode=0o700)
    file = raw / f"{_SHA}.fit"
    file.touch(mode=0o600)
    file.write_bytes(_BYTES)
    store.store_original_file(_SHA, f"raw/{file.name}", "coros_provided_fit", len(_BYTES), "old")
    with store.connection() as db:
        for label, sport in ((_LABEL, 100), ("synthetic:other", 101), ("synthetic:unproven", 100)):
            db.execute(
                """INSERT INTO source_records (provider, external_id, sport, raw_json, fetched_at)
                   VALUES ('coros', ?, ?, ?, 'legacy-source-time')""",
                (label, str(sport), json.dumps({"labelId": label, "sportType": sport})),
            )
    store.set_state(_KEY, {"status": "downloaded", "sha256": _SHA})
    return store, file


@pytest.fixture
def seeded(tmp_path, monkeypatch):
    store, file = _seed_v1(tmp_path, monkeypatch)
    store.migrate()
    return store, file


def _snapshot(store, *tables):
    with store.connection() as db:
        return [db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall() for table in tables]


def test_v1_to_v3_migration_is_db_only(tmp_path, monkeypatch):
    store, file = _seed_v1(tmp_path, monkeypatch)
    tables = ("source_records", "state", "original_files", "activities", "source_links")
    before = _snapshot(store, *tables)
    with store.connection() as db:
        assert db.execute("SELECT version FROM schema_migrations").fetchone()[0] == 1
        assert db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='fit_acquisitions'"
        ).fetchone() is None
    real_open = os.open

    def guarded_open(path, flags, *args, **kwargs):
        assert os.fspath(path) in (str(store.path), store.path.name)
        return real_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as guard:
        guard.setattr(storage, "SCHEMA_VERSION", 3)
        guard.setattr(os, "open", guarded_open)
        guard.setattr(
            legacy_fit, "_verify_file", lambda *args: pytest.fail("attempted verification"),
        )
        store.migrate()
        migrated = _snapshot(store, "schema_migrations")
        store.migrate()
        assert _snapshot(store, "schema_migrations") == migrated
    assert [r[0] for r in migrated[0]] == [1, 2, 3]
    assert _snapshot(store, *tables) == before
    assert _snapshot(store, "fit_acquisitions", "source_file_relations") == [[], []]
    assert file.read_bytes() == _BYTES


def test_v3_to_v4_preserves_verified_legacy_evidence(tmp_path, monkeypatch):
    store, file = _seed_v1(tmp_path, monkeypatch)
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 3)
        store.migrate()
    assert verify(store).outcomes[0].status == "verified"
    legacy_tables = (
        "source_records", "component_acquisitions", "original_files", "state",
        "fit_acquisitions", "source_file_relations", "source_links",
    )
    before = _snapshot(store, *legacy_tables)
    assert [row[0] for row in _snapshot(store, "schema_migrations")[0]] == [1, 2, 3]
    store.migrate()
    versions = [row[0] for row in _snapshot(store, "schema_migrations")[0]]
    assert versions == list(range(1, storage.SCHEMA_VERSION + 1))
    assert _snapshot(store, *legacy_tables) == before
    assert _snapshot(store, "live_fit_acquisitions", "live_fit_source_file_relations") == [[], []]
    assert verify(store).outcomes[0].status == "already_verified"
    assert file.read_bytes() == _BYTES


def test_acquisition_migrates_shared_fit_without_inference(seeded):
    store, _ = seeded
    store.set_state("coros:fit:synthetic:other:101", {"status": "downloaded", "sha256": _SHA})
    store.set_state("unrelated", {"status": "downloaded", "sha256": _SHA})
    before = _snapshot(store, "state", "original_files")
    first = verify(store, limit=1)
    assert first.outcomes[0].status == "verified" and first.next_cursor is not None
    second = verify(storage.Store(store.path), cursor=first.next_cursor, limit=1)
    assert second.outcomes[0].status == "verified" and second.next_cursor is None
    tables = ("fit_acquisitions", "source_file_relations")
    acquisitions, relations = _snapshot(store, *tables)
    assert [tuple(row) for row in relations] == [(1, _SHA, 1), (2, _SHA, 2)]
    assert _snapshot(store, "state", "original_files") == before
    assert _snapshot(store, "activities", "source_links") == [[], []]
    assert all(row["origin"] == "legacy_coros_fit_verification_v1" for row in acquisitions)
    assert json.loads(acquisitions[0]["provenance_json"])["legacy_source_fetched_at"] == (
        "legacy-source-time"
    )
    assert [r.status for r in verify(store).outcomes] == ["already_verified", "already_verified"]
    assert _snapshot(store, *tables) == [acquisitions, relations]


@pytest.mark.parametrize(("change", "reason"), [
    ("missing", "missing_file"), ("truncated", "size_mismatch"),
    ("tampered", "digest_mismatch"), ("fifo", "unsafe_file"),
    ("symlink", "unsafe_file"), ("raw_symlink", "unsafe_directory"),
    ("public_file", "unsafe_file"), ("public_raw", "unsafe_directory"),
])
def test_source_file_relation_rejects_missing_or_tampered_fit(seeded, change, reason):
    store, file = seeded
    if change == "truncated":
        file.write_bytes(_BYTES[:-1])
    elif change == "tampered":
        file.write_bytes(bytes([_BYTES[0] ^ 1]) + _BYTES[1:])
    elif change == "public_file":
        file.chmod(0o644)
    elif change == "public_raw":
        file.parent.chmod(0o755)
    elif change == "raw_symlink":
        target = file.parent.rename(file.parent.with_name("temp"))
        file.parent.symlink_to(target, target_is_directory=True)
    else:
        file.unlink()
        if change == "fifo":
            os.mkfifo(file, 0o600)
        elif change == "symlink":
            target = file.with_name("other.fit")
            target.touch(mode=0o600)
            target.write_bytes(_BYTES)
            file.symlink_to(target)
    _assert_unresolved(store, reason)


def _assert_unresolved(store, reason):
    def retained():
        with store.connection() as db:
            db.text_factory = bytes
            return [db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                    for table in ("state", "original_files", "source_records")]

    before = retained()
    result = verify(store).outcomes[0]
    assert asdict(result) == {"state_id": 1, "status": "unresolved", "reason": reason}
    assert _snapshot(store, "fit_acquisitions", "source_file_relations") == [[], []]
    assert retained() == before


@pytest.mark.parametrize(("sql", "reason"), [
    ("UPDATE state SET key='coros:fit:synthetic:01'", "malformed_key"),
    ("UPDATE state SET key='coros:fit:'", "malformed_key"),
    ("UPDATE state SET key='coros:fit:orphan:100'", "missing_source"),
    ("UPDATE state SET value_json='{'", "malformed_state"),
    ("UPDATE state SET value_json='[]'", "malformed_state"),
    ("UPDATE state SET value_json='{}'", "not_downloaded"),
    ('''UPDATE state SET value_json='{"status":"downloaded"}' ''', "invalid_digest"),
    ('''UPDATE state SET value_json='{"status":"downloaded","sha256":"../other"}' ''',
     "invalid_digest"),
    ("UPDATE state SET key='coros:fit:strava-only:100'", "missing_source"),
    ("UPDATE state SET value_json=CAST(X'FF' AS TEXT)", "malformed_state"),
    ("UPDATE state SET key=CAST(X'636F726F733A6669743AFF' AS TEXT)", "malformed_key"),
    ("UPDATE source_records SET raw_json=CAST(X'FF' AS TEXT)", "malformed_source"),
    ("UPDATE source_records SET sport='101'", "source_identity_mismatch"),
    ("UPDATE source_records SET raw_json='{'", "malformed_source"),
    ('''UPDATE source_records SET raw_json='{"labelId":"wrong","sportType":100}' ''',
     "source_identity_mismatch"),
    (f'''UPDATE source_records SET raw_json='{{"labelId":"{_LABEL}","sportType":true}}' ''',
     "source_identity_mismatch"),
    ("DELETE FROM original_files", "missing_original"),
    ("UPDATE original_files SET source='local_fit'", "invalid_original_metadata"),
    ("UPDATE original_files SET relative_path='raw/../other.fit'", "invalid_original_metadata"),
    ("UPDATE original_files SET bytes=50000001", "invalid_original_metadata"),
    ("UPDATE original_files SET bytes=1", "size_mismatch"),
])
def test_invalid_legacy_evidence_is_visible(seeded, sql, reason):
    store, _ = seeded
    with store.connection() as db:
        db.execute(sql)
    _assert_unresolved(store, reason)


@pytest.mark.parametrize("retained_in", ["state", "observation", "raw_acquisition"])
def test_conflicting_label_sports_are_quarantined(seeded, retained_in):
    store, _ = seeded
    conflicting = {"labelId": _LABEL, "sportType": 103}
    if retained_in == "state":
        store.set_state(f"coros:fit:{_LABEL}:103", {"status": "downloaded", "sha256": _SHA})
    elif retained_in == "observation":
        store.upsert_source("coros", _LABEL, conflicting, sport="103")
    else:
        store.record_acquisition(
            1, "detail", conflicting, coros_identity=(_LABEL, 100), matching_inputs={},
            parser_version="test", normalizer_version="test",
        )
    _assert_unresolved(store, "conflicting_sports")


def test_unresolved_page_advances_without_associating_unmarked_bytes(seeded):
    store, file = seeded
    with store.connection() as db:
        db.execute("UPDATE state SET key='coros:fit:missing-sport'")
    store.set_state("coros:fit:orphan:100", {"status": "downloaded", "sha256": _SHA})
    first = verify(store, limit=1)
    assert first.outcomes[0].reason == "malformed_key"
    assert first.next_cursor is not None
    second = verify(store, limit=1, cursor=first.next_cursor)
    assert second.outcomes[0].reason == "missing_source"
    assert second.next_cursor is None
    with store.connection() as db:
        db.execute("DELETE FROM state")
    assert verify(store).outcomes == ()
    assert _snapshot(store, "fit_acquisitions", "source_file_relations") == [[], []]
    assert len(_snapshot(store, "original_files")[0]) == 1
    assert file.read_bytes() == _BYTES


def test_mutation_during_hash_is_rejected(seeded, monkeypatch):
    store, file = seeded
    real_read = os.read

    def changed(fd, count):
        data = real_read(fd, count)
        if data:
            file.write_bytes(data[::-1])
        return data

    monkeypatch.setattr(legacy_fit.os, "read", changed)
    _assert_unresolved(store, "file_changed")


def test_writer_lock_and_symlink_ancestor(seeded, tmp_path):
    store, _ = seeded
    with exclusive_lock(tmp_path / ".writer.lock"), pytest.raises(ProcessLocked):
        verify(store)
    inner = tmp_path / "inner"
    inner.mkdir(mode=0o700)
    link = inner / "link"
    link.symlink_to(tmp_path, target_is_directory=True)
    (tmp_path / "child").mkdir(mode=0o700)
    with pytest.raises(PermissionError, match="unavailable or unsafe") as exc:
        verify(storage.Store(link / "child" / "coaching.sqlite3"))
    assert str(tmp_path) not in str(exc.value)
    assert not (tmp_path / "child" / ".writer.lock").exists()


def test_acquisition_relation_atomic_and_source_bound(seeded):
    store, _ = seeded
    with store.connection() as db:
        db.execute("""CREATE TRIGGER test_abort_relation BEFORE INSERT ON source_file_relations
                      BEGIN SELECT RAISE(ABORT, 'test injected failure'); END""")
    with pytest.raises(legacy_fit.LegacyFitStorageError, match="SQLite code") as failure:
        verify(store)
    assert "test injected failure" not in str(failure.value)
    assert failure.value.__suppress_context__
    assert _snapshot(store, "fit_acquisitions", "source_file_relations") == [[], []]
    with store.connection() as db:
        db.execute("DROP TRIGGER test_abort_relation")
    assert verify(store).outcomes[0].status == "verified"
    with store.connection() as db:
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("INSERT INTO source_file_relations VALUES (2, ?, 1)", (_SHA,))
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("UPDATE fit_acquisitions SET verified_at='changed'")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("DELETE FROM fit_acquisitions")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            db.execute("INSERT OR REPLACE INTO fit_acquisitions SELECT * FROM fit_acquisitions")
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


def _quarantined_detail(store):
    return store.record_acquisition(
        1, "detail", {"labelId": "different", "sportType": 103},
        coros_identity=(_LABEL, 100), matching_inputs={},
        parser_version="test", normalizer_version="test",
    )


def _replace_quarantined_detail(db, acquisition_id):
    db.execute(
        """INSERT OR REPLACE INTO component_acquisitions
           SELECT id, source_record_id, component, 'success', ?, raw_sha256,
                  provenance_json, identity_json, fetched_at, parser_version,
                  normalizer_version, evidence_schema_version, evidence_json, matching_fingerprint
           FROM component_acquisitions WHERE id=?""",
        (json.dumps({"labelId": _LABEL, "sportType": 100}), acquisition_id),
    )


def test_same_source_quarantine_and_component_replacement_guard(seeded):
    store, _ = seeded
    result = _quarantined_detail(store)
    assert result.status == "quarantined"
    assert _quarantined_detail(store) == result  # Normal dedup does not attempt a replacement.
    before = _snapshot(store, "component_acquisitions", "coros_identity_observations")
    with store.connection() as db:
        db.execute("PRAGMA recursive_triggers=OFF")
        with pytest.raises(sqlite3.IntegrityError, match="component acquisition is immutable"):
            _replace_quarantined_detail(db, result.acquisition_id)
        with pytest.raises(sqlite3.IntegrityError, match="component acquisition is immutable"):
            db.execute(
                """INSERT OR REPLACE INTO component_acquisitions
                   SELECT 999, source_record_id, component, status, raw_json, raw_sha256,
                          provenance_json, identity_json, fetched_at, parser_version,
                          normalizer_version, evidence_schema_version, evidence_json,
                          matching_fingerprint FROM component_acquisitions WHERE id=?""",
                (result.acquisition_id,),
            )
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert _snapshot(store, "component_acquisitions", "coros_identity_observations") == before
    _assert_unresolved(store, "conflicting_source_identity")


def test_retained_quarantine_blocks_even_if_old_component_was_replaced(tmp_path, monkeypatch):
    store, _ = _seed_v1(tmp_path, monkeypatch)
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 2)
        store.migrate()
    result = _quarantined_detail(store)
    assert result.status == "quarantined"
    with store.connection() as db:
        db.execute("PRAGMA recursive_triggers=OFF")
        _replace_quarantined_detail(db, result.acquisition_id)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert db.execute(
            """SELECT a.status, o.outcome FROM component_acquisitions a
               JOIN coros_identity_observations o ON o.acquisition_id=a.id WHERE a.id=?""",
            (result.acquisition_id,),
        ).fetchone()[:] == ("success", "quarantined")
    store.migrate()
    _assert_unresolved(store, "conflicting_source_identity")


@pytest.mark.parametrize("value", ["X'53594E544845544943'", "CAST(X'FF' AS TEXT)", "'  '"])
@pytest.mark.parametrize("timestamp", ["state", "source"])
def test_malformed_provenance_timestamp_does_not_abort_page(seeded, timestamp, value):
    store, _ = seeded
    store.set_state("coros:fit:synthetic:other:101", {"status": "downloaded", "sha256": _SHA})
    with store.connection() as db:
        if timestamp == "state":
            db.execute(f"UPDATE state SET updated_at={value} WHERE key=?", (_KEY,))
        else:
            db.execute(f"UPDATE source_records SET fetched_at={value} WHERE id=1")
    page = verify(store)
    assert [asdict(outcome) for outcome in page.outcomes] == [
        {"state_id": 1, "status": "unresolved", "reason": f"malformed_{timestamp}_timestamp"},
        {"state_id": 2, "status": "verified", "reason": None},
    ]
    assert [tuple(row) for row in _snapshot(store, "source_file_relations")[0]] == [(2, _SHA, 1)]


def test_legacy_minus_one_rows_do_not_block_implicit_inserts(tmp_path, monkeypatch):
    store, _ = _seed_v1(tmp_path, monkeypatch)
    with store.connection() as db:
        db.execute("UPDATE source_records SET id=-1 WHERE id=1")
        db.execute("UPDATE original_files SET rowid=-1")
    store.migrate()
    assert verify(store).outcomes[0].status == "verified"
    assert store.upsert_source("strava", "unrelated", {}) > 0
    assert store.store_original_file("0" * 64, "raw/unrelated.fit", "local_fit", 10, None)
    tables = ("source_records", "original_files", "source_file_relations")
    before = _snapshot(store, *tables)
    with store.connection() as db:
        db.execute("PRAGMA recursive_triggers=OFF")
        with pytest.raises(sqlite3.IntegrityError, match="source ID -1 is reserved"):
            db.execute(
                """INSERT OR REPLACE INTO source_records
                   (_rowid_, provider, external_id, raw_json, fetched_at)
                   VALUES (-1,'strava','different','{}','synthetic')""",
            )
        with pytest.raises(sqlite3.IntegrityError, match="original rowid -1 is reserved"):
            db.execute(
                """INSERT OR REPLACE INTO original_files
                   (oid, sha256, source, relative_path, acquired_at, bytes)
                   VALUES (-1,'different','local_fit','raw/different.fit','synthetic',10)""",
            )
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert _snapshot(store, *tables) == before
    assert verify(store).outcomes[0].status == "already_verified"


@pytest.mark.parametrize("legacy_id", [-2, (1 << 63) - 1])
def test_store_allocates_positive_ids_at_legacy_rowid_boundaries(tmp_path, monkeypatch, legacy_id):
    store, file = _seed_v1(tmp_path, monkeypatch)
    with store.connection() as db:
        db.execute("DELETE FROM source_records WHERE id<>1")
        db.execute("UPDATE source_records SET id=?", (legacy_id,))
        db.execute("UPDATE original_files SET rowid=?", (legacy_id,))
    # Seed a real schema-2 component with the chosen rowid before schema 3 adds guards.
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 2)
        legacy.setattr(acquisition_storage, "next_positive_rowid_sql", lambda _: str(legacy_id))
        store.migrate()
    store.migrate()
    assert verify(store).outcomes[0].status == "verified"
    assert store.upsert_source("strava", "new-1", {}) == 1
    assert store.upsert_source("strava", "new-1", {}) == 1
    assert store.upsert_source("strava", "new-2", {}) == 2
    for char in ("0", "1"):
        args = (char * 64, f"raw/new-{char}.fit", "local_fit", 10, None)
        assert store.store_original_file(*args)
        assert not store.store_original_file(*args)
    with store.connection() as db:
        for table in ("source_records", "original_files", "component_acquisitions"):
            ids = {row[0] for row in db.execute(f"SELECT rowid FROM {table}")}
            assert ids == {legacy_id, 1, 2}
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert not store.store_original_file(
        _SHA, f"raw/{file.name}", "coros_provided_fit", len(_BYTES), "old",
    )
    assert verify(store).outcomes[0].status == "already_verified"


@pytest.mark.parametrize("raw_only", [False, True])
def test_pre_schema3_rekey_does_not_move_legacy_evidence(tmp_path, monkeypatch, raw_only):
    store, _ = _seed_v1(tmp_path, monkeypatch)
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 2)
        store.migrate()
    with store.connection() as db:
        db.execute("UPDATE source_records SET external_id='replacement-label' WHERE id=1")
        db.execute(
            """INSERT INTO source_records(id, provider, external_id, sport, raw_json, fetched_at)
               SELECT 99, provider, ?, sport, raw_json, fetched_at
               FROM source_records WHERE id=1""",
            (_LABEL,),
        )
        if raw_only:
            db.execute("DROP TRIGGER coros_identity_observations_no_delete")
            db.execute("DELETE FROM coros_identity_observations")
    store.migrate()
    _assert_unresolved(store, "conflicting_source_binding")


@pytest.mark.parametrize("recursive", [0, 1])
def test_referenced_parent_guards_allow_normal_refresh(seeded, recursive):
    store, file = seeded
    source_attempts = (
        "UPDATE source_records SET external_id='different' WHERE id=1",
        "UPDATE source_records SET provider='strava' WHERE id=1",
        "UPDATE source_records SET rowid=99 WHERE id=1",
        "UPDATE OR REPLACE source_records SET rowid=1 WHERE id=2",
        "DELETE FROM source_records WHERE id=1",
        "INSERT OR REPLACE INTO source_records SELECT * FROM source_records WHERE id=1",
        "INSERT OR REPLACE INTO source_records SELECT 99, activity_id, provider, external_id,"
        " sport, started_at_utc, distance_m, raw_json, fetched_at FROM source_records WHERE id=1",
    )
    originals = (
        "UPDATE original_files SET sha256='different'",
        "UPDATE original_files SET relative_path='different'",
        "UPDATE original_files SET source='different'",
        "UPDATE original_files SET bytes=1",
        "DELETE FROM original_files",
        "INSERT OR REPLACE INTO original_files SELECT * FROM original_files",
        "INSERT OR REPLACE INTO original_files SELECT 'different', activity_id, source,"
        " relative_path, acquired_at, parser_version, bytes FROM original_files",
    )
    # Component references protect source identity before FIT verification too.
    with store.connection() as db:
        db.execute(f"PRAGMA recursive_triggers={recursive}")
        for statement in source_attempts:
            with pytest.raises(sqlite3.IntegrityError, match="referenced source identity"):
                db.execute(statement)
    assert verify(store).outcomes[0].status == "verified"
    with store.connection() as db:
        db.execute(f"PRAGMA recursive_triggers={recursive}")
        for statement in originals:
            with pytest.raises(sqlite3.IntegrityError, match="verified original metadata"):
                db.execute(statement)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert store.upsert_source(
        "coros", _LABEL, {"labelId": _LABEL, "sportType": 100, "title": "changed"}, sport="100",
    ) == 1
    assert not store.store_original_file(
        _SHA, f"raw/{file.name}", "coros_provided_fit", len(_BYTES), "old",
    )
    assert verify(store).outcomes[0].status == "already_verified"


@pytest.mark.parametrize(("scope", "count"), [("label", 2), ("source", 2), ("markers", 2)])
def test_conflict_scan_fails_closed_on_concordant_history(seeded, monkeypatch, scope, count):
    store, _ = seeded
    monkeypatch.setattr(legacy_fit, "_MAX_CONFLICT_ROWS", count)
    for i in range(3):
        if scope == "markers":
            store.set_state(f"coros:fit:{_LABEL}:prefix{i}:100", {})
        else:
            raw = {"labelId": _LABEL, "sportType": 100} if scope == "label" else {}
            store.record_acquisition(
                1, "detail", {**raw, "version": i}, coros_identity=(_LABEL, 100),
                matching_inputs={}, parser_version="test", normalizer_version="test",
            )
    _assert_unresolved(store, "conflict_check_limit")


@pytest.mark.parametrize("state_id", [-1, 0])
def test_nonpositive_legacy_marker_ids_are_not_silently_skipped(seeded, state_id):
    store, _ = seeded
    with store.connection() as db:
        db.execute("UPDATE state SET rowid=?", (state_id,))
    with pytest.raises(legacy_fit.LegacyFitStorageError, match="nonpositive row IDs"):
        verify(store)
    assert _snapshot(store, "fit_acquisitions", "source_file_relations") == [[], []]


@pytest.mark.parametrize("target", ["directory", "database"])
@pytest.mark.parametrize("moment", ["before_open", "opening", "before_commit"])
def test_namespace_swap_aborts_without_linking_either_db(tmp_path, monkeypatch, target, moment):
    current = tmp_path / "current"
    replacement = tmp_path / "replacement"
    current.mkdir(mode=0o700)
    replacement.mkdir(mode=0o700)
    store, _ = _seed_v1(current, monkeypatch)
    other, corrupt = _seed_v1(replacement, monkeypatch)
    store.migrate()
    other.migrate()
    corrupt.write_bytes(b"wrong file")
    moved = tmp_path / "moved"
    old_database = current / "moved.sqlite3"

    def swap():
        if target == "directory":
            current.rename(moved)
            replacement.rename(current)
        else:
            store.path.rename(old_database)
            other.path.rename(store.path)

    real_connection = storage.Store.connection
    real_verify = legacy_fit._verify_file
    real_check = legacy_fit._Namespace.check
    swapped = False

    def check(self):
        nonlocal swapped
        if moment == "before_open" and not swapped:
            swapped = True
            swap()
        real_check(self)

    @contextmanager
    def connection(self):
        nonlocal swapped
        if moment == "opening" and not swapped:
            swapped = True
            swap()
        with real_connection(self) as db:
            yield db

    def verify_file(*args):
        nonlocal swapped
        result = real_verify(*args)
        if moment == "before_commit" and not swapped:
            swapped = True
            swap()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(legacy_fit._Namespace, "check", check)
        patch.setattr(storage.Store, "connection", connection)
        patch.setattr(legacy_fit, "_verify_file", verify_file)
        with pytest.raises(legacy_fit.LegacyFitStorageError, match="identity changed") as error:
            verify(store)
        assert str(tmp_path) not in str(error.value)
    assert swapped
    # Restore names after an open SQLite transaction (and its WAL) closed.
    if target == "directory":
        current.rename(replacement)
        moved.rename(current)
    else:
        store.path.rename(other.path)
        old_database.rename(store.path)
    for database in (store, other):
        assert _snapshot(database, "fit_acquisitions", "source_file_relations") == [[], []]
