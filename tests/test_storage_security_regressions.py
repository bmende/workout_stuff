"""Regression coverage for the private-directory and migration review findings."""

import gzip
import sqlite3

import pytest

import coaching.fit as fit
import coaching.storage as storage


def test_database_rejects_existing_public_parent(tmp_path):
    parent = tmp_path / "public"
    parent.mkdir(mode=0o755)
    parent.chmod(0o755)
    with pytest.raises(PermissionError):
        storage.Store(parent / "coaching.sqlite3").migrate()
    assert not (parent / "coaching.sqlite3").exists()


def test_database_sidecars_private(tmp_path):
    path = tmp_path / "coaching.sqlite3"
    store = storage.Store(path)
    store.migrate()
    with store.connection() as db:
        db.execute("CREATE TABLE sidecar_check(value TEXT)")
        db.execute("INSERT INTO sidecar_check VALUES ('synthetic')")
        for suffix in ("-wal", "-shm"):
            sidecar = path.with_name(path.name + suffix)
            assert sidecar.exists()
            assert sidecar.stat().st_mode & 0o077 == 0


def test_failing_migration_rolls_back_schema_and_version(tmp_path, monkeypatch):
    store = storage.Store(tmp_path / "coaching.sqlite3")
    store.migrate()
    with store.connection() as db:
        schema_before = [tuple(row) for row in db.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        )]
        versions_before = [tuple(row) for row in db.execute(
            "SELECT version, applied_at FROM schema_migrations ORDER BY version"
        )]
    next_version = storage.SCHEMA_VERSION + 1
    monkeypatch.setattr(storage, "SCHEMA_VERSION", next_version)
    monkeypatch.setitem(
        storage._MIGRATIONS,
        next_version,
        "CREATE TABLE rollback_probe(id INTEGER);\nINSERT INTO missing_table VALUES (1);\n",
    )
    with pytest.raises(sqlite3.OperationalError):
        store.migrate()
    with store.connection() as db:
        assert not db.execute(
            "SELECT name FROM sqlite_master WHERE name='rollback_probe'"
        ).fetchall()
        assert not db.execute(
            "SELECT version FROM schema_migrations WHERE version=?", (next_version,)
        ).fetchall()
        assert [tuple(row) for row in db.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        )] == schema_before
        assert [tuple(row) for row in db.execute(
            "SELECT version, applied_at FROM schema_migrations ORDER BY version"
        )] == versions_before


def test_fit_decompression_failure_cleans_private_temp(tmp_path, monkeypatch):
    raw = tmp_path / "raw"
    raw.mkdir(mode=0o700)
    source = tmp_path / "synthetic.fit.gz"
    source.write_bytes(gzip.compress(b"synthetic" * 100))
    monkeypatch.setattr(fit, "MAX_FIT_BYTES", 50)
    with pytest.raises(fit.FitImportError):
        with fit._decoder_path(source, raw):
            pytest.fail("oversize decompression must not reach decoder")
    assert not list(raw.iterdir())


def test_fit_rejects_public_raw_directory(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir(mode=0o755)
    raw.chmod(0o755)
    source = tmp_path / "synthetic.fit"
    source.write_bytes(b"synthetic")
    with pytest.raises(fit.FitImportError, match="not private"):
        fit.import_fit(source, raw)
