"""SQLite storage. The first milestone supports one writing process at a time."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .acquisition_storage import (
    MIGRATION_2,
    SUMMARY_VERSION,
    AcquisitionResult,
    acquisition_write,
    backfill_legacy,
    projected_evidence,
    record_component,
)
from .auto_link_schema import MIGRATION_16
from .coros_maintenance_schema import MIGRATION_13
from .coros_queue_schema import MIGRATION_8, migrate_legacy_coro_jobs
from .decision_schema import MIGRATION_11
from .evidence_schema import MIGRATION_9
from .fit_storage import MIGRATION_3
from .live_fit_schema import MIGRATION_4, MIGRATION_5, MIGRATION_15
from .match_schema import MIGRATION_10
from .match_work_schema import MIGRATION_12
from .sqlite_ids import next_positive_rowid_sql
from .strava_queue_schema import MIGRATION_6, MIGRATION_7, MIGRATION_14

SCHEMA_VERSION = 16
INVENTORY_DEFAULT_LIMIT = 20
INVENTORY_MAX_LIMIT = 100
_MAX_SQLITE_INTEGER = (1 << 63) - 1

_MIGRATION_1 = """
CREATE TABLE IF NOT EXISTS activities (
    id INTEGER PRIMARY KEY,
    sport_class TEXT NOT NULL DEFAULT 'unknown',
    started_at_utc TEXT,
    distance_m REAL,
    explicit_link_key TEXT UNIQUE,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS source_records (
    id INTEGER PRIMARY KEY,
    activity_id INTEGER REFERENCES activities(id),
    provider TEXT NOT NULL,
    external_id TEXT NOT NULL,
    sport TEXT,
    started_at_utc TEXT,
    distance_m REAL,
    raw_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    UNIQUE(provider, external_id)
);
CREATE TABLE IF NOT EXISTS original_files (
    sha256 TEXT PRIMARY KEY,
    activity_id INTEGER REFERENCES activities(id),
    source TEXT NOT NULL,
    relative_path TEXT NOT NULL UNIQUE,
    acquired_at TEXT NOT NULL,
    parser_version TEXT,
    bytes INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS source_links (
    source_record_id INTEGER PRIMARY KEY REFERENCES source_records(id),
    activity_id INTEGER NOT NULL REFERENCES activities(id),
    confirmed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS state (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_attempts (
    provider TEXT PRIMARY KEY,
    next_due_at TEXT,
    retry_after_at TEXT,
    checkpoint_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 0
);
"""
_MIGRATIONS = {
    1: _MIGRATION_1, 2: MIGRATION_2, 3: MIGRATION_3,
    4: MIGRATION_4, 5: MIGRATION_5, 6: MIGRATION_6, 7: MIGRATION_7, 8: MIGRATION_8,
    9: MIGRATION_9, 10: MIGRATION_10, 11: MIGRATION_11, 12: MIGRATION_12, 13: MIGRATION_13,
    14: MIGRATION_14, 15: MIGRATION_15, 16: MIGRATION_16,
}


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _secure_database_path(path: Path, *, create: bool = True) -> None:
    """Ensure the database and its parent are private before SQLite can open them."""
    parent = path.parent
    try:
        parent_info = parent.lstat()
    except FileNotFoundError:
        if not create:
            raise
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        parent_info = parent.lstat()
    uid = getattr(os, "getuid", lambda: parent_info.st_uid)()
    if (
        stat.S_ISLNK(parent_info.st_mode)
        or not stat.S_ISDIR(parent_info.st_mode)
        or parent_info.st_uid != uid
        or parent_info.st_mode & 0o077
    ):
        raise PermissionError(f"database directory is not private to its owner: {parent}")
    try:
        info = path.lstat()
    except FileNotFoundError:
        if not create:
            raise
        flags = os.O_RDWR | os.O_CREAT | os.O_EXCL
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        try:
            fd = os.open(path, flags, 0o600)
        except FileExistsError:
            info = path.lstat()
        else:
            os.close(fd)
            return
    if not stat.S_ISREG(info.st_mode):
        raise PermissionError(f"database path is not a regular file: {path}")
    uid = getattr(os, "getuid", lambda: info.st_uid)()
    if info.st_uid != uid or info.st_mode & 0o077:
        raise PermissionError(f"database file is not private to its owner: {path}")


class Store:
    def __init__(self, path: Path):
        self.path = path

    def migrate(self) -> None:
        _secure_database_path(self.path)
        with self.connection() as connection:
            connection.execute(
                """CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    applied_at TEXT NOT NULL
                )"""
            )
            applied = {
                row[0] for row in connection.execute("SELECT version FROM schema_migrations")
            }
            for version in range(1, SCHEMA_VERSION + 1):
                if version in applied:
                    continue
                statements = []
                statement = []
                for line in _MIGRATIONS[version].splitlines():
                    statement.append(line)
                    if sqlite3.complete_statement("\n".join(statement)):
                        statements.append("\n".join(statement))
                        statement = []
                if statement:
                    raise sqlite3.OperationalError("incomplete migration statement")
                connection.execute("SAVEPOINT migration")
                try:
                    for sql in statements:
                        connection.execute(sql)
                    if version == 2:
                        backfill_legacy(connection)
                    if version == 8:
                        migrate_legacy_coro_jobs(connection)
                    connection.execute(
                        "INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                        (version, utc_now()),
                    )
                    connection.execute("RELEASE SAVEPOINT migration")
                except BaseException:
                    connection.execute("ROLLBACK TO SAVEPOINT migration")
                    connection.execute("RELEASE SAVEPOINT migration")
                    raise

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        _secure_database_path(self.path)
        connection = sqlite3.connect(self.path)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA recursive_triggers = ON")
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA busy_timeout=5000")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        """Read one consistent snapshot without creating or migrating the database."""
        _secure_database_path(self.path, create=False)
        connection = sqlite3.connect(self.path.absolute().as_uri() + "?mode=ro", uri=True)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("BEGIN")
            yield connection
        finally:
            connection.close()

    def upsert_source(
        self,
        provider: str,
        external_id: str,
        payload: dict,
        *,
        sport: str | None = None,
        started_at_utc: str | None = None,
        distance_m: float | None = None,
        elapsed_seconds: int | None = None,
        ended_at_utc: str | None = None,
        projection_version: str = SUMMARY_VERSION,
        connection: sqlite3.Connection | None = None,
        provenance: dict | None = None,
    ) -> int:
        """Record summary history and maintain the legacy source projection.

        Elapsed and end are explicit evidence inputs, not legacy source columns.
        Conflicting COROS observations are stored but do not replace the projection.
        When supplied, the Store connection is committed or rolled back by the caller.
        """
        if connection is None:
            with self.connection() as db:
                return self.upsert_source(
                    provider, external_id, payload, sport=sport, started_at_utc=started_at_utc,
                    distance_m=distance_m, elapsed_seconds=elapsed_seconds,
                    ended_at_utc=ended_at_utc, projection_version=projection_version,
                    connection=db, provenance=provenance,
                )
        db = connection
        external_id = str(external_id)
        raw_json, fetched_at = json.dumps(payload, sort_keys=True), utc_now()
        with acquisition_write(db):
            db.execute(
                f"""INSERT INTO source_records(id, provider, external_id, raw_json, fetched_at)
                   SELECT {next_positive_rowid_sql('source_records')}, ?, ?, '{{}}', ?
                   WHERE NOT EXISTS (
                       SELECT 1 FROM source_records WHERE provider=? AND external_id=?
                   )""",
                (provider, external_id, fetched_at, provider, external_id),
            )
            source_id = db.execute(
                "SELECT id FROM source_records WHERE provider=? AND external_id=?",
                (provider, external_id),
            ).fetchone()[0]
            result = record_component(
                db, source_id, "summary", payload,
                matching_inputs=projected_evidence(
                    sport, started_at_utc, distance_m,
                    elapsed_seconds=elapsed_seconds, ended_at_utc=ended_at_utc,
                ),
                fetched_at=fetched_at, parser_version=projection_version,
                normalizer_version=projection_version,
                provenance=provenance or {"origin": "upsert_source"},
                _compatibility_summary=True, _projected_sport=sport,
            )
            if result.status == "success":
                db.execute(
                    """UPDATE source_records SET sport=?, started_at_utc=?, distance_m=?,
                           raw_json=?, fetched_at=? WHERE id=?""",
                    (sport, started_at_utc, distance_m, raw_json, fetched_at, source_id),
                )
        return source_id

    def record_acquisition(
        self,
        source_record_id: int,
        component: str,
        raw_payload: object,
        *,
        matching_inputs: dict,
        parser_version: str,
        normalizer_version: str,
        provenance: dict | None = None,
        fetched_at: str | None = None,
        coros_identity: tuple[str, int] | None = None,
        promote: bool = True,
        connection: sqlite3.Connection | None = None,
    ) -> AcquisitionResult:
        """Record validated JSON evidence, optionally without current promotion.

        This does not update the compatibility projection in ``source_records``.
        Only the first fetch time and provenance are retained for duplicate content.
        Pass an open Store connection to include this write in a larger transaction.
        """
        if connection is None:
            with self.connection() as db:
                return self.record_acquisition(
                    source_record_id, component, raw_payload, matching_inputs=matching_inputs,
                    parser_version=parser_version, normalizer_version=normalizer_version,
                    provenance=provenance, fetched_at=fetched_at, coros_identity=coros_identity,
                    promote=promote, connection=db,
                )
        with acquisition_write(connection):
            return record_component(
                connection, source_record_id, component, raw_payload,
                matching_inputs=matching_inputs, parser_version=parser_version,
                normalizer_version=normalizer_version, provenance=provenance,
                fetched_at=utc_now() if fetched_at is None else fetched_at,
                coros_identity=coros_identity, promote=promote,
            )

    def store_original_file(
        self,
        sha256: str,
        relative_path: str,
        source: str,
        byte_count: int,
        parser_version: str | None,
    ) -> bool:
        """Persist original-file provenance once; ``False`` means known content."""
        with self.connection() as db:
            cursor = db.execute(
                f"""INSERT OR IGNORE INTO original_files(
                    rowid, sha256, relative_path, source, acquired_at, parser_version, bytes
                ) SELECT {next_positive_rowid_sql('original_files')}, ?, ?, ?, ?, ?, ?
                WHERE NOT EXISTS (
                    SELECT 1 FROM original_files WHERE sha256=? OR relative_path=?
                )""",
                (sha256, relative_path, source, utc_now(), parser_version, byte_count,
                 sha256, relative_path),
            )
            return cursor.rowcount == 1

    def create_activity(
        self, sport_class: str, started_at_utc: str | None, distance_m: float | None
    ) -> int:
        with self.connection() as db:
            cursor = db.execute(
                """INSERT INTO activities(sport_class, started_at_utc, distance_m, created_at)
                VALUES (?, ?, ?, ?)""",
                (sport_class, started_at_utc, distance_m, utc_now()),
            )
            return int(cursor.lastrowid)

    def _inventory_page(self, query: str, limit: int, offset: int) -> list[dict]:
        if not isinstance(limit, int) or not 1 <= limit <= INVENTORY_MAX_LIMIT:
            raise ValueError(f"limit must be an integer from 1 to {INVENTORY_MAX_LIMIT}")
        if not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if offset > _MAX_SQLITE_INTEGER:
            return []  # Past any possible page, without overflowing SQLite's integer binding.
        with self.connection() as db:
            return [dict(row) for row in db.execute(query, (limit, offset))]

    def list_activities(
        self, *, limit: int = INVENTORY_DEFAULT_LIMIT, offset: int = 0
    ) -> list[dict]:
        """List canonical rows, including those without a confirmed source link."""
        return self._inventory_page(
            """SELECT id AS activity_id, sport_class, started_at_utc, distance_m
            FROM activities ORDER BY id LIMIT ? OFFSET ?""",
            limit,
            offset,
        )

    def list_sources(self, *, limit: int = INVENTORY_DEFAULT_LIMIT, offset: int = 0) -> list[dict]:
        """List source records and their explicitly confirmed links, if any."""
        return self._inventory_page(
            """SELECT s.id AS source_record_id, s.provider, s.sport,
                      s.started_at_utc, s.distance_m, s.fetched_at,
                      link.activity_id, link.confirmed_at
            FROM source_records AS s
            LEFT JOIN source_links AS link ON link.source_record_id = s.id
            ORDER BY s.id LIMIT ? OFFSET ?""",
            limit,
            offset,
        )

    def list_files(self, *, limit: int = INVENTORY_DEFAULT_LIMIT, offset: int = 0) -> list[dict]:
        """List original-file metadata without paths or inferred associations."""
        return self._inventory_page(
            """SELECT sha256, source, parser_version, acquired_at, bytes
            FROM original_files ORDER BY sha256 LIMIT ? OFFSET ?""",
            limit,
            offset,
        )

    def sport_totals(self) -> dict[str, dict[str, float | int | None]]:
        """Count each active canonical once; standalone and legacy rows remain active."""
        with self.connection() as db:
            rows = db.execute(
                """SELECT CASE WHEN a.sport_class IN ('run', 'outdoor_ride', 'virtual_ride',
                                                       'ebike_ride') THEN a.sport_class
                               ELSE 'unknown' END AS sport,
                    COUNT(*) AS count,
                    COUNT(*) - COUNT(a.distance_m) AS unknown_distance_count,
                    SUM(a.distance_m) AS distance_m
                FROM activities AS a LEFT JOIN canonical_lifecycle c ON c.activity_id=a.id
                WHERE c.active IS NOT 0
                GROUP BY sport ORDER BY sport"""
            ).fetchall()
        return {row["sport"]: {key: row[key] for key in (
            "count", "distance_m", "unknown_distance_count")} for row in rows}

    def set_state(self, key: str, value: dict) -> None:
        with self.connection() as db:
            db.execute(
                """INSERT INTO state(key, value_json, updated_at) VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json=excluded.value_json,
                    updated_at=excluded.updated_at""",
                (key, json.dumps(value, sort_keys=True), utc_now()),
            )

    def get_state(self, key: str) -> dict | None:
        with self.connection() as db:
            row = db.execute("SELECT value_json FROM state WHERE key=?", (key,)).fetchone()
            return json.loads(row["value_json"]) if row else None
