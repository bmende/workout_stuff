import gzip
import hashlib
import os
import stat
import struct

import pytest

import coaching.storage as storage
from coaching.fit import import_fit, review_fit
from coaching.storage import Store


def _fit_crc(data: bytes) -> int:
    table = (
        0x0000,
        0xCC01,
        0xD801,
        0x1400,
        0xF001,
        0x3C00,
        0x2800,
        0xE401,
        0xA001,
        0x6C00,
        0x7800,
        0xB401,
        0x5000,
        0x9C01,
        0x8801,
        0x4400,
    )
    crc = 0
    for byte in data:
        crc = (crc >> 4) ^ table[crc & 0xF] ^ table[byte & 0xF]
        crc = (crc >> 4) ^ table[crc & 0xF] ^ table[byte >> 4]
    return crc


def minimal_fit() -> bytes:
    # A valid empty FIT file: header CRC and file CRC, no data records.
    header = bytearray(struct.pack("<BBHI4s", 14, 0x10, 0x0100, 0, b".FIT"))
    header.extend(struct.pack("<H", _fit_crc(header)))
    return bytes(header) + struct.pack("<H", _fit_crc(header))


def test_new_database_is_private_before_direct_connection(tmp_path):
    path = tmp_path / "nested" / "coaching.sqlite3"
    store = Store(path)

    with store.connection() as db:
        assert db.execute("SELECT 1").fetchone()[0] == 1

    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_rejects_symlink_and_insecure_existing_database(tmp_path):
    target = tmp_path / "target.sqlite3"
    target.touch()
    link = tmp_path / "coaching.sqlite3"
    link.symlink_to(target)
    with pytest.raises(PermissionError):
        Store(link).connection().__enter__()

    insecure = tmp_path / "insecure.sqlite3"
    insecure.touch(mode=0o644)
    with pytest.raises(PermissionError):
        Store(insecure).connection().__enter__()


def test_version_one_migration_is_ordered_and_idempotent(tmp_path, monkeypatch):
    path = tmp_path / "coaching.sqlite3"
    store = Store(path)
    with monkeypatch.context() as legacy:
        legacy.setattr(storage, "SCHEMA_VERSION", 1)
        store.migrate()
    with store.connection() as db:
        db.execute("UPDATE schema_migrations SET applied_at='old' WHERE version=1")

    store.migrate()
    with store.connection() as db:
        migrations = [tuple(row) for row in db.execute(
            "SELECT version, applied_at FROM schema_migrations ORDER BY version"
        )]
        assert [row[0] for row in migrations] == list(range(1, storage.SCHEMA_VERSION + 1))
        assert migrations[0] == (1, "old")
        assert db.execute("SELECT name FROM sqlite_master WHERE name='activities'").fetchone()
    store.migrate()
    with store.connection() as db:
        assert [tuple(row) for row in db.execute(
            "SELECT version, applied_at FROM schema_migrations ORDER BY version"
        )] == migrations


def test_gz_fit_review_and_import_preserve_original_and_clean_temp(tmp_path):
    original = minimal_fit()
    source = tmp_path / "activity.fit.gz"
    with gzip.open(source, "wb") as archive:
        archive.write(original)

    raw_dir = tmp_path / "raw"
    digest, stored = import_fit(source, raw_dir)
    assert digest == hashlib.sha256(source.read_bytes()).hexdigest()
    assert stored.read_bytes() == source.read_bytes()

    review = review_fit(stored, "synthetic")
    assert review.metrics["record_count"] == 0
    assert not list(raw_dir.glob(".*.decoded.tmp"))


def test_direct_connection_does_not_expose_wrong_owner_when_supported(tmp_path):
    if not hasattr(os, "chown") or not hasattr(os, "getuid") or os.getuid() == 0:
        pytest.skip("requires non-root ownership check")
    path = tmp_path / "wrong-owner.sqlite3"
    path.touch(mode=0o600)
    try:
        os.chown(path, os.getuid() + 1, -1)
    except PermissionError:
        pytest.skip("cannot create wrong-owner fixture")
    with pytest.raises(PermissionError):
        with Store(path).connection():
            pass
